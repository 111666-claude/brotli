package brotli

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

var errTestSource = errors.New("test: network stream closed")

// errorReader returns all of its data and its error from the first Read call,
// then io.EOF. This models a transport that hands back the last chunk and the
// transport error together.
type errorReader struct {
	data []byte
	err  error
	done bool
}

func (r *errorReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	return copy(p, r.data), r.err
}

// chunkedErrorReader delivers at most one byte per call and attaches err to the
// final byte; later calls return io.EOF.
type chunkedErrorReader struct {
	data  []byte
	err   error
	index int
}

func (r *chunkedErrorReader) Read(p []byte) (int, error) {
	if r.index >= len(r.data) {
		return 0, io.EOF
	}
	last := r.index == len(r.data)-1
	p[0] = r.data[r.index]
	r.index++
	if last {
		return 1, r.err
	}
	return 1, nil
}

func compressSample(t *testing.T) (data, compressed []byte) {
	t.Helper()
	data = make([]byte, 300)
	for i := range data {
		data[i] = byte(i*37+11) ^ byte(i/7)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return data, buf.Bytes()
}

// A source that returns the final compressed chunk together with a transport
// error must not have its error replaced by io.ErrUnexpectedEOF when the
// truncated stream turns out to need that missing input.
func TestReaderSourceErrorTruncated(t *testing.T) {
	data, compressed := compressSample(t)
	if len(compressed) < 2 {
		t.Fatalf("compressed sample too short: %d", len(compressed))
	}
	truncated := compressed[:len(compressed)-1]

	r := NewReader(&errorReader{data: truncated, err: errTestSource})
	got, err := io.ReadAll(r)
	if !errors.Is(err, errTestSource) {
		t.Fatalf("got error %v; want %v", err, errTestSource)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("decoded %d bytes, want the %d-byte sample", len(got), len(data))
	}
}

func TestReaderSourceErrorChunkedAndSmallOutput(t *testing.T) {
	data, compressed := compressSample(t)
	truncated := compressed[:len(compressed)-1]

	r := NewReader(&chunkedErrorReader{data: truncated, err: errTestSource})
	var got []byte
	buf := make([]byte, 3) // small output buffer exercises short output paths
	for {
		n, err := r.Read(buf)
		if n > 0 {
			got = append(got, buf[:n]...)
		}
		if err != nil {
			if !errors.Is(err, errTestSource) {
				t.Fatalf("got error %v; want %v", err, errTestSource)
			}
			break
		}
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("decoded %d bytes, want the %d-byte sample", len(got), len(data))
	}
}

// Malformed Brotli input is reported as a Brotli error, not as the source
// error that happened to accompany the bad bytes.
func TestReaderBadDataWithSourceError(t *testing.T) {
	bad := append([]byte{0xff, 0xff, 0xff}, make([]byte, 20)...)
	r := NewReader(&errorReader{data: bad, err: errTestSource})
	_, err := io.ReadAll(r)
	if err == nil {
		t.Fatal("malformed stream accepted")
	}
	if errors.Is(err, errTestSource) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		t.Fatalf("malformed stream reported as %v", err)
	}
}

// A complete stream followed by more compressed bytes is excessive input,
// regardless of the error the source reported with them.
func TestReaderExcessiveInputWithSourceError(t *testing.T) {
	_, compressed := compressSample(t)
	data := append(append([]byte{}, compressed...), compressed...)
	r := NewReader(&errorReader{data: data, err: errTestSource})
	_, err := io.ReadAll(r)
	if !errors.Is(err, errExcessiveInput) {
		t.Fatalf("got error %v; want %v", err, errExcessiveInput)
	}
}

// A complete stream whose final chunk carries a transport error must still
// decode cleanly: the error is about bytes after a valid stream, so it is not
// an error of this stream. A final io.EOF is likewise just the end of input.
func TestReaderCompleteStreamWithTrailerError(t *testing.T) {
	data, compressed := compressSample(t)
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"io.EOF", io.EOF},
		{"sentinel", errTestSource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReader(&errorReader{data: compressed, err: tc.err})
			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("complete stream reported error %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("decoded %d bytes, want %d", len(got), len(data))
			}
		})
	}
}

func TestReaderResetAfterSourceError(t *testing.T) {
	data, compressed := compressSample(t)
	truncated := compressed[:len(compressed)-1]

	r := NewReader(&errorReader{data: truncated, err: errTestSource})
	if _, err := io.ReadAll(r); !errors.Is(err, errTestSource) {
		t.Fatalf("got error %v; want %v", err, errTestSource)
	}
	if err := r.Reset(bytes.NewReader(compressed)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("after Reset: decoded %d bytes, err %v", len(got), err)
	}
}

func TestReaderCompleteStreamNoSourceError(t *testing.T) {
	data, compressed := compressSample(t)
	got, err := io.ReadAll(NewReader(bytes.NewReader(compressed)))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("baseline decode: len=%d err=%v", len(got), err)
	}
}
