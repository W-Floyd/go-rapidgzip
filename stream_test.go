package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"errors"
	"io"
	"runtime"
	"testing"
	"time"
)

// onlyReader hides io.ReaderAt and io.Seeker so the non-seekable streaming
// path is exercised.
type onlyReader struct{ r io.Reader }

func (o *onlyReader) Read(p []byte) (int, error) { return o.r.Read(p) }

func TestNonSeekableParallelDecode(t *testing.T) {
	payload := makePayload(13, 4<<20)
	for _, ms := range []bool{true, false} {
		comp := gz(t, payload, stdgzip.DefaultCompression)
		want := payload
		if ms {
			comp = append(comp, gz(t, payload[:1000], stdgzip.DefaultCompression)...)
			want = append(append([]byte{}, payload...), payload[:1000]...)
		}
		r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(comp)}, WithWorkers(4), WithChunkSize(64<<10), WithMultistream(ms))
		if err != nil {
			t.Fatalf("ms=%v: %v", ms, err)
		}
		if parallelOf(r) == nil {
			t.Fatalf("ms=%v: non-seekable input did not use parallel path", ms)
		}
		got, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("ms=%v: %v", ms, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("ms=%v: mismatch (got %d, want %d)", ms, len(got), len(want))
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNonSeekableUsesParallelPath(t *testing.T) {
	payload := makePayload(13, 2<<20)
	comp := gz(t, payload, stdgzip.BestSpeed)
	r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(comp)}, WithWorkers(3), WithChunkSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if parallelOf(r) == nil {
		t.Fatal("expected parallel path for non-seekable stream")
	}
	if parallelOf(r) == nil || parallelOf(r).dec == nil {
		t.Fatal("parallel decoder not initialized")
	}
}

func TestNonSeekableParallelSmallInput(t *testing.T) {
	payload := makePayload(17, 3000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(comp)}, WithWorkers(4), WithChunkSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("small input mismatch")
	}
}

func TestNonSeekableParallelTruncated(t *testing.T) {
	payload := makePayload(19, 2<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	trunc := comp[:len(comp)-5]
	r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(trunc)}, WithWorkers(4), WithChunkSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	_, err = io.ReadAll(r)
	if err == nil {
		t.Fatal("expected error for truncated stream")
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, ErrChecksum) && !errors.Is(err, ErrCorrupt) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNonSeekableParallelCorruptCRC(t *testing.T) {
	payload := makePayload(23, 2<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	comp[len(comp)-8] ^= 0xff
	r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(comp)}, WithWorkers(4), WithChunkSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	_, err = io.ReadAll(r)
	if !errors.Is(err, ErrChecksum) {
		t.Fatalf("expected ErrChecksum, got %v", err)
	}
}

func TestNonSeekableParallelClose(t *testing.T) {
	before := runtime.NumGoroutine()
	payload := makePayload(29, 8<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(comp)}, WithWorkers(4), WithChunkSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 128<<10)
	if _, err := r.Read(buf); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutines did not exit after Close: before=%d now=%d", before, runtime.NumGoroutine())
}

func TestNonSeekableParallelReadBuffer(t *testing.T) {
	payload := makePayload(31, 32<<20)
	comp := gz(t, payload, stdgzip.BestSpeed)
	r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(comp)}, WithWorkers(4), WithChunkSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rab := parallelOf(r).stream.buf
	var got []byte
	var peak int
	for {
		b, err := r.ReadBuffer()
		got = append(got, b...)
		rab.mu.Lock()
		held := 0
		for _, blk := range rab.blocks {
			held += len(blk.data)
		}
		rab.mu.Unlock()
		peak = max(peak, held)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("ReadBuffer mismatch on non-seekable stream")
	}
	if int64(peak) > rab.maxBytes {
		t.Fatalf("read-ahead held %d bytes of %d compressed, cap %d", peak, len(comp), rab.maxBytes)
	}
}
