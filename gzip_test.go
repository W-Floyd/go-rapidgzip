package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"io"
	"testing"
)

// compile-time drop-in compatibility assertions against stdlib compress/gzip.
var (
	_ io.Reader                        = (*Reader)(nil)
	_ io.Closer                        = (*Reader)(nil)
	_ io.WriterTo                      = (*Reader)(nil)
	_ func(io.Reader) (*Reader, error) = NewReader
)

func gz(t testing.TB, data []byte, level int) []byte {
	t.Helper()
	var b bytes.Buffer
	w, err := stdgzip.NewWriterLevel(&b, level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestBasicDecode(t *testing.T) {
	payloads := [][]byte{nil, []byte("a"), []byte("hello world hello world")}
	for _, p := range payloads {
		comp := gz(t, p, stdgzip.DefaultCompression)
		r, err := NewReader(bytes.NewReader(comp))
		if err != nil {
			t.Fatalf("NewReader: %v", err)
		}
		got, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if !bytes.Equal(got, p) {
			t.Fatalf("got %q want %q", got, p)
		}
	}
}

func TestFallbackIdentical(t *testing.T) {
	comp := gz(t, bytes.Repeat([]byte("abc"), 1000), stdgzip.BestCompression)
	for _, opts := range [][]Option{nil, {WithWorkers(1)}} {
		r, err := NewReaderWithOptions(bytes.NewReader(comp), opts...)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte("abc"), 1000)) {
			t.Fatal("mismatch")
		}
	}
}
