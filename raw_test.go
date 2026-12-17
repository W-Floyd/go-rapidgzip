package gzip

import (
	"bytes"
	"compress/flate"
	stdgzip "compress/gzip"
	"errors"
	"io"
	"testing"
)

func deflateBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var comp bytes.Buffer
	w, err := flate.NewWriter(&comp, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return comp.Bytes()
}

// readerOnly hides io.ReaderAt/io.Seeker so the non-seekable stream path runs.
type readerOnly struct{ r io.Reader }

func (r readerOnly) Read(p []byte) (int, error) { return r.r.Read(p) }

func TestRawReaderMatchesStdlibFlate(t *testing.T) {
	payload := makePayload(701, 1<<20)
	comp := deflateBytes(t, payload)
	for _, ws := range []int{1, 2, 4, 8} {
		r, err := NewRawReader(bytes.NewReader(comp), WithWorkers(ws))
		if err != nil {
			t.Fatalf("workers=%d: NewRawReader: %v", ws, err)
		}
		got, rerr := io.ReadAll(r)
		if rerr != nil {
			t.Fatalf("workers=%d: ReadAll: %v", ws, rerr)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("workers=%d: output mismatch (got %d bytes, want %d)", ws, len(got), len(payload))
		}
		if err := r.Reset(bytes.NewReader(comp)); err != nil {
			t.Fatalf("workers=%d: Reset: %v", ws, err)
		}
		if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("workers=%d: after Reset: %d bytes, err %v", ws, len(got), err)
		}
		r.Close()
	}
	// Non-seekable source.
	r, err := NewRawReader(readerOnly{bytes.NewReader(comp)}, WithWorkers(4))
	if err != nil {
		t.Fatalf("stream: NewRawReader: %v", err)
	}
	defer r.Close()
	got, rerr := io.ReadAll(r)
	if rerr != nil {
		t.Fatalf("stream: ReadAll: %v", rerr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("stream: output mismatch")
	}
}

func TestTruncatedInputReturnsUnexpectedEOF(t *testing.T) {
	payload := makePayload(702, 1<<20)
	rawComp := deflateBytes(t, payload)
	gzComp := gz(t, payload, stdgzip.DefaultCompression)
	for _, tc := range []struct {
		name string
		comp []byte
		open func(b []byte, opts ...Option) (*Reader, error)
	}{
		{"raw-at", rawComp, func(b []byte, opts ...Option) (*Reader, error) {
			return NewRawReaderAt(bytes.NewReader(b), int64(len(b)), opts...)
		}},
		{"raw-stream", rawComp, func(b []byte, opts ...Option) (*Reader, error) {
			return NewRawReader(readerOnly{bytes.NewReader(b)}, opts...)
		}},
		{"gzip-at", gzComp, func(b []byte, opts ...Option) (*Reader, error) {
			return NewReaderAt(bytes.NewReader(b), int64(len(b)), opts...)
		}},
		{"gzip-stream", gzComp, func(b []byte, opts ...Option) (*Reader, error) {
			return NewReaderWithOptions(readerOnly{bytes.NewReader(b)}, opts...)
		}},
	} {
		for _, workers := range []int{1, 4} {
			for _, cut := range []int{5, len(tc.comp) / 2, len(tc.comp) - 1} {
				r, err := tc.open(tc.comp[:cut], WithWorkers(workers))
				if err == nil {
					_, err = io.Copy(io.Discard, r)
					r.Close()
				}
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Errorf("%s w%d cut@%d: err = %v, want io.ErrUnexpectedEOF", tc.name, workers, cut, err)
				}
			}
		}
	}
}

// TestStreamEndWithTrailingBytes checks that bytes after the stream are
// ignored and that StreamEnd reports where the stream really ended.
func TestStreamEndWithTrailingBytes(t *testing.T) {
	payload := makePayload(703, 600000)
	rawComp := deflateBytes(t, payload)
	gzComp := gz(t, payload, stdgzip.DefaultCompression)
	for _, junk := range []int{0, 1, 100} {
		trailing := make([]byte, junk)
		for i := range trailing {
			trailing[i] = byte(i*7 + 1)
		}
		for _, tc := range []struct {
			name string
			comp []byte
			open func(full []byte, opts ...Option) (*Reader, error)
		}{
			{"raw-at", rawComp, func(full []byte, opts ...Option) (*Reader, error) {
				return NewRawReaderAt(bytes.NewReader(full), int64(len(full)), opts...)
			}},
			{"raw-at-checkpoints", rawComp, func(full []byte, opts ...Option) (*Reader, error) {
				return NewRawReaderAt(bytes.NewReader(full), int64(len(full)), append(opts, WithLiveCheckpoints(func(Checkpoint) {}))...)
			}},
			{"gzip-at-checkpoints", gzComp, func(full []byte, opts ...Option) (*Reader, error) {
				return NewReaderAt(bytes.NewReader(full), int64(len(full)), append(opts, WithMultistream(false), WithLiveCheckpoints(func(Checkpoint) {}))...)
			}},
			{"raw-stream", rawComp, func(full []byte, opts ...Option) (*Reader, error) {
				return NewRawReader(readerOnly{bytes.NewReader(full)}, opts...)
			}},
			{"gzip-at", gzComp, func(full []byte, opts ...Option) (*Reader, error) {
				return NewReaderAt(bytes.NewReader(full), int64(len(full)), append(opts, WithMultistream(false))...)
			}},
			{"gzip-stream", gzComp, func(full []byte, opts ...Option) (*Reader, error) {
				return NewReaderWithOptions(readerOnly{bytes.NewReader(full)}, append(opts, WithMultistream(false))...)
			}},
		} {
			full := append(append([]byte(nil), tc.comp...), trailing...)
			var ends []int64
			for _, workers := range []int{1, 4} {
				r, err := tc.open(full, WithWorkers(workers))
				if err != nil {
					t.Fatalf("%s junk=%d w%d: %v", tc.name, junk, workers, err)
				}
				if _, ok := r.StreamEnd(); ok {
					t.Fatalf("%s junk=%d w%d: StreamEnd known before EOF", tc.name, junk, workers)
				}
				got, rerr := io.ReadAll(r)
				if rerr != nil {
					t.Fatalf("%s junk=%d w%d: ReadAll: %v", tc.name, junk, workers, rerr)
				}
				if !bytes.Equal(got, payload) {
					t.Fatalf("%s junk=%d w%d: output mismatch: got %d bytes, want %d", tc.name, junk, workers, len(got), len(payload))
				}
				end, ok := r.StreamEnd()
				if !ok || (end+7)/8 != int64(len(tc.comp)) {
					t.Fatalf("%s junk=%d w%d: StreamEnd = %d, %v; want byte %d", tc.name, junk, workers, end, ok, len(tc.comp))
				}
				ends = append(ends, end)
				r.Close()
			}
			if ends[0] != ends[1] {
				t.Errorf("%s junk=%d: StreamEnd differs by path: %v", tc.name, junk, ends)
			}
		}
	}
}

func TestRawReaderAtReadAt(t *testing.T) {
	payload := makePayload(704, 800000)
	comp := deflateBytes(t, payload)
	r, err := NewRawReaderAt(bytes.NewReader(comp), int64(len(comp)), WithWorkers(4))
	if err != nil {
		t.Fatalf("NewRawReaderAt: %v", err)
	}
	defer r.Close()
	got, rerr := io.ReadAll(r)
	if rerr != nil {
		t.Fatalf("ReadAll: %v", rerr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("sequential output mismatch")
	}
	if _, err := r.ReadAt(make([]byte, 10), 0); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("ReadAt without index: got %v, want ErrNoIndex", err)
	}
}

func TestRawReaderAtIndexedReadAt(t *testing.T) {
	payload := makePayload(705, 1<<20)
	comp := deflateBytes(t, payload)
	ra := bytes.NewReader(comp)
	r, err := NewRawReaderAt(ra, int64(len(comp)), WithWorkers(4), WithKeepIndex(true), WithIndexSpacing(256<<10))
	if err != nil {
		t.Fatalf("NewRawReaderAt: %v", err)
	}
	got, rerr := io.ReadAll(r)
	if rerr != nil {
		t.Fatalf("ReadAll: %v", rerr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("sequential output mismatch")
	}
	ix, ierr := r.Index()
	if ierr != nil {
		t.Fatalf("Index: %v", ierr)
	}
	if len(ix.Points) < 2 {
		t.Fatalf("expected >=2 index points, got %d", len(ix.Points))
	}
	ix.UncompressedSize = int64(len(payload))
	r2, err := NewRawReaderAt(bytes.NewReader(comp), int64(len(comp)), WithWorkers(4), WithIndex(ix))
	if err != nil {
		t.Fatalf("NewRawReaderAt indexed: %v", err)
	}
	defer r2.Close()
	for _, off := range []int64{0, 1000, 500000, int64(len(payload)) - 100} {
		buf := make([]byte, 100)
		n, rerr := r2.ReadAt(buf, off)
		if rerr != nil {
			t.Fatalf("ReadAt(%d): %v", off, rerr)
		}
		if n != 100 || !bytes.Equal(buf, payload[off:off+100]) {
			t.Fatalf("ReadAt(%d) mismatch", off)
		}
	}
}
