package brotli

import (
	"errors"
	"io"
)

type decodeError int

func (err decodeError) Error() string {
	return "brotli: " + string(decoderErrorString(int(err)))
}

var errExcessiveInput = errors.New("brotli: excessive input")
var errInvalidState = errors.New("brotli: invalid state")

// readBufSize is a "good" buffer size that avoids excessive round-trips
// between C and Go but doesn't waste too much memory on buffering.
// It is arbitrarily chosen to be equal to the constant used in io.Copy.
const readBufSize = 32 * 1024

// ReaderOptions controls optional Brotli decoding features.
type ReaderOptions struct {
	// LargeWindow accepts the large-window extension defined by RFC 9841.
	// It is disabled by default. Applications such as PDF readers may require it.
	LargeWindow bool
}

// NewReader creates a new Reader reading the given reader.
func NewReader(src io.Reader) *Reader {
	return NewReaderOptions(src, ReaderOptions{})
}

// NewReaderOptions creates a Reader with the supplied decoding options.
func NewReaderOptions(src io.Reader, options ReaderOptions) *Reader {
	r := &Reader{largeWindow: options.LargeWindow}
	r.Reset(src)
	return r
}

// Reset discards the Reader's state and makes it equivalent to the result of
// its original state from NewReader, but reading from src instead.
// This permits reusing a Reader rather than allocating a new one.
// Error is always nil
func (r *Reader) Reset(src io.Reader) error {
	if r.error_code < 0 {
		// There was an unrecoverable error, leaving the Reader's state
		// undefined. Clear out everything but the buffers.
		*r = Reader{
			largeWindow:      r.largeWindow,
			buf:              r.buf,
			block_type_trees: r.block_type_trees,
			literal_hgroup: huffmanTreeGroup{
				htrees: r.literal_hgroup.htrees,
				codes:  r.literal_hgroup.codes,
			},
			distance_hgroup: huffmanTreeGroup{
				htrees: r.distance_hgroup.htrees,
				codes:  r.distance_hgroup.codes,
			},
			insert_copy_hgroup: huffmanTreeGroup{
				htrees: r.insert_copy_hgroup.htrees,
				codes:  r.insert_copy_hgroup.codes,
			},
		}
	}

	decoderStateInit(r)
	r.large_window = r.largeWindow
	r.src = src
	r.srcErr = nil
	r.srcDone = false
	if r.buf == nil {
		r.buf = make([]byte, readBufSize)
	}
	r.in = r.buf[:0]
	return nil
}

// srcError returns the error that made the source stop providing input.
// An io.EOF before the decoder reached stateDone means the compressed stream
// was cut short, so it is reported as io.ErrUnexpectedEOF. Any other error
// (typically a transport error returned alongside the final bytes) is
// returned unchanged so callers can recognize it with errors.Is.
func (r *Reader) srcError() error {
	if r.srcErr == io.EOF && r.state != stateDone {
		return io.ErrUnexpectedEOF
	}
	return r.srcErr
}

// readSrc performs one read from the underlying source. It fills r.in with
// any data the source returned. If the source returns an error along with
// data, the error is remembered but not returned: the data is decoded first
// and the error only surfaces if the decoder needs more input. It must only
// be called while srcDone is false.
func (r *Reader) readSrc() error {
	m, readErr := r.src.Read(r.buf)
	if m > 0 {
		r.in = r.buf[:m]
		if readErr != nil {
			r.srcErr = readErr
			r.srcDone = true
		}
		return nil
	}
	if readErr == nil {
		// A (0, nil) read is not terminal; proxy it to the caller.
		return nil
	}
	r.srcDone = true
	r.srcErr = readErr
	return r.srcError()
}

func (r *Reader) Read(p []byte) (n int, err error) {
	if !decoderHasMoreOutput(r) && len(r.in) == 0 {
		if r.srcDone {
			if r.state == stateDone {
				// The decoded stream is complete, so any error the source
				// reported with its last chunk concerns bytes after the
				// stream and is not an error of this stream.
				return 0, io.EOF
			}
			return 0, r.srcError()
		}
		if err := r.readSrc(); err != nil {
			return 0, err
		}
		if len(r.in) == 0 {
			// The source returned (0, nil): proxy it.
			return 0, nil
		}
	}

	if len(p) == 0 {
		return 0, nil
	}

	for {
		var written uint
		in_len := uint(len(r.in))
		out_len := uint(len(p))
		in_remaining := in_len
		out_remaining := out_len
		result := decoderDecompressStream(r, &in_remaining, &r.in, &out_remaining, &p)
		written = out_len - out_remaining
		n = int(written)

		switch result {
		case decoderResultSuccess:
			if len(r.in) > 0 || r.buffer_length > 0 {
				return n, errExcessiveInput
			}
			return n, nil
		case decoderResultError:
			return n, decodeError(decoderGetErrorCode(r))
		case decoderResultNeedsMoreOutput:
			if n == 0 {
				return 0, io.ErrShortBuffer
			}
			return n, nil
		case decoderNeedsMoreInput:
		}

		if len(r.in) != 0 {
			return 0, errInvalidState
		}

		// Calling r.src.Read may block. Don't block if we have data to return.
		if n > 0 {
			return n, nil
		}

		// Top off the buffer.
		if r.srcDone {
			// Decoding needs more input, but the source already ended.
			if r.state == stateDone {
				return 0, io.EOF
			}
			return 0, r.srcError()
		}
		if err := r.readSrc(); err != nil {
			return 0, err
		}
		if len(r.in) == 0 {
			// The source returned (0, nil): proxy it.
			return 0, nil
		}
	}
}
