package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"errors"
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

// failAt returns errSource for any read reaching byte off.
type failAt struct {
	data []byte
	off  int64
}

var errSource = errors.New("source failed")

func (f failAt) ReadAt(p []byte, off int64) (int, error) {
	if off+int64(len(p)) > f.off {
		n := max(0, copy(p, f.data[off:min(f.off, int64(len(f.data)))]))
		return n, errSource
	}
	return copy(p, f.data[off:]), nil
}

func TestSourceErrorPropagates(t *testing.T) {
	payload := makePayload(41, 1<<20)
	gzComp := gz(t, payload, stdgzip.DefaultCompression)
	rawComp := deflateBytes(t, payload)
	for _, tc := range []struct {
		name string
		comp []byte
		open func(r io.Reader, ra io.ReaderAt, size int64, opts ...Option) (*Reader, error)
	}{
		{"gzip", gzComp, func(_ io.Reader, ra io.ReaderAt, size int64, opts ...Option) (*Reader, error) {
			return NewReaderAt(ra, size, opts...)
		}},
		{"gzip-stream", gzComp, func(r io.Reader, _ io.ReaderAt, _ int64, opts ...Option) (*Reader, error) {
			return NewReaderWithOptions(r, opts...)
		}},
		{"raw", rawComp, func(_ io.Reader, ra io.ReaderAt, size int64, opts ...Option) (*Reader, error) {
			return NewRawReaderAt(ra, size, opts...)
		}},
		{"raw-stream", rawComp, func(r io.Reader, _ io.ReaderAt, _ int64, opts ...Option) (*Reader, error) {
			return NewRawReader(r, opts...)
		}},
	} {
		for _, workers := range []int{1, 4} {
			for _, at := range []int64{4, int64(len(tc.comp) / 2)} {
				src := failAt{data: tc.comp, off: at}
				r, err := tc.open(io.NewSectionReader(src, 0, int64(len(tc.comp))), src, int64(len(tc.comp)), WithWorkers(workers))
				if err == nil {
					_, err = io.Copy(io.Discard, r)
					r.Close()
				}
				if !errors.Is(err, errSource) {
					t.Errorf("%s w%d fail@%d: err = %v, want errSource", tc.name, workers, at, err)
				}
			}
		}
	}
}
