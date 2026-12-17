package gzip

import (
	"bytes"
	"compress/flate"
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

func TestRawReaderTruncatedReturnsError(t *testing.T) {
	payload := makePayload(702, 1<<20)
	comp := deflateBytes(t, payload)
	trunc := comp[:len(comp)/2]
	r, err := NewRawReader(bytes.NewReader(trunc), WithWorkers(4))
	if err != nil {
		t.Fatalf("NewRawReader: %v", err)
	}
	defer r.Close()
	got, rerr := io.ReadAll(r)
	if rerr == nil {
		t.Fatalf("expected error from truncated raw stream, got %d bytes", len(got))
	}
	if len(got) >= len(payload) {
		t.Fatalf("truncated stream produced full payload")
	}
}

func TestRawReaderTrailingBytesIgnored(t *testing.T) {
	payload := makePayload(703, 600000)
	comp := deflateBytes(t, payload)
	trailing := make([]byte, 100)
	for i := range trailing {
		trailing[i] = byte(i*7 + 1)
	}
	full := append(append([]byte(nil), comp...), trailing...)
	r, err := NewRawReader(bytes.NewReader(full), WithWorkers(4))
	if err != nil {
		t.Fatalf("NewRawReader: %v", err)
	}
	defer r.Close()
	got, rerr := io.ReadAll(r)
	if rerr != nil {
		t.Fatalf("ReadAll: %v", rerr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("output mismatch: got %d bytes, want %d", len(got), len(payload))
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
