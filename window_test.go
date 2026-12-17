package gzip

import (
	"bytes"
	"io"
	"testing"
)

func TestWindowCompressionRoundTrip(t *testing.T) {
	ws := 32768
	rnd := make([]byte, ws)
	for i := range rnd {
		rnd[i] = byte(i*73 + 19)
	}
	rep := bytes.Repeat([]byte("abcd"), ws/4)
	for _, w := range [][]byte{rnd, rep} {
		enc := compressWindow(w)
		if enc == nil {
			t.Fatal("compressWindow(nil input) = nil")
		}
		enc2 := compressWindow(w)
		if !bytes.Equal(enc, enc2) {
			t.Fatal("compressWindow not deterministic")
		}
		got, err := decompressWindow(enc, ws)
		if err != nil {
			t.Fatalf("decompressWindow: %v", err)
		}
		if !bytes.Equal(got, w) {
			t.Fatal("window round-trip mismatch")
		}
	}
	if compressWindow(nil) != nil {
		t.Fatal("compressWindow(nil) != nil")
	}
	// Uncompressed dense windows pass through unchanged.
	if got, err := decompressWindow(rep, ws); err != nil || !bytes.Equal(got, rep) {
		t.Fatalf("dense passthrough: %v", err)
	}
}

func TestSparseUsedWindowEncoding(t *testing.T) {
	window := make([]byte, maxMatchOffset)
	for i := range window {
		window[i] = byte(i*31 + 7)
	}
	var l spanList
	l.add(markerSpan{dst: 2, src: 5 - maxMatchOffset, length: 1})
	l.add(markerSpan{dst: 3, src: 100 - maxMatchOffset, length: 1})
	l.add(markerSpan{dst: 4, src: 5 - maxMatchOffset, length: 1})
	l.add(markerSpan{dst: 5, src: 20000 - maxMatchOffset, length: 1})
	used := l.usedWindowIndices()
	want := []uint16{5, 100, 20000}
	if len(used) != len(want) {
		t.Fatalf("usedWindowIndices = %v, want %v", used, want)
	}
	for i := range want {
		if used[i] != want[i] {
			t.Fatalf("usedWindowIndices = %v, want %v", used, want)
		}
	}
	enc := sparseWindowFromUsed(window, used)
	if len(enc) >= len(window) {
		t.Fatalf("sparse encoding %d bytes not smaller than dense %d", len(enc), len(window))
	}
	sparse, err := decompressWindow(enc, maxMatchOffset)
	if err != nil {
		t.Fatalf("decompress sparse: %v", err)
	}
	if len(sparse) != maxMatchOffset {
		t.Fatalf("sparse window len %d != %d", len(sparse), maxMatchOffset)
	}
	for _, idx := range used {
		if sparse[idx] != window[idx] {
			t.Fatalf("sparse window[%d] = %d, want %d", idx, sparse[idx], window[idx])
		}
	}
	out := make([]byte, 8)
	l2 := spanList{spans: append([]markerSpan(nil), l.spans...)}
	wantOut := append([]byte(nil), out...)
	if err := l.patch(window, wantOut); err != nil {
		t.Fatal(err)
	}
	if err := l2.patch(sparse, out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out, wantOut) {
		t.Fatal("marker resolution differs between dense and sparse windows")
	}
	// Empty span list -> no used indices.
	var empty spanList
	if u := empty.usedWindowIndices(); len(u) != 0 {
		t.Fatalf("usedWindowIndices on literals = %v", u)
	}
}

func TestDenseWindow(t *testing.T) {
	partial := []byte("hello")
	d := denseWindow(partial, 32768)
	if len(d) != 32768 {
		t.Fatalf("len %d", len(d))
	}
	if !bytes.Equal(d[32768-5:], partial) || !bytes.Equal(d[:32768-5], make([]byte, 32763)) {
		t.Fatal("denseWindow must left-align partial window")
	}
	if got := denseWindow(nil, 32768); got != nil {
		t.Fatalf("denseWindow(nil) = %v, want nil", got)
	}
}

func TestSparseWindowIsSmaller(t *testing.T) {
	window := make([]byte, maxMatchOffset)
	for i := range window {
		window[i] = byte(i*17 + 3)
	}
	used := []uint16{10, 20, 30}
	enc := sparseWindowFromUsed(window, used)
	if len(enc) >= maxMatchOffset {
		t.Fatalf("sparse encoding %d >= dense %d", len(enc), maxMatchOffset)
	}
	cp := sparseWindowFromUsed(window, used)
	if !bytes.Equal(enc, cp) {
		t.Fatal("sparseWindowFromUsed not deterministic")
	}
}

func TestSparseWindowIndexRoundTrip(t *testing.T) {
	payload := makePayload(31, 4<<20)
	comp := gz(t, payload, BestSpeed)
	dense, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(1<<20), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	sparse, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(1<<20), WithSparseWindows(true), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := sparse.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ReadIndexBytes(raw)
	if err != nil {
		t.Fatalf("ReadIndexBytes: %v", err)
	}
	if parsed.PointCount() != dense.PointCount() {
		t.Fatalf("point count %d != %d", parsed.PointCount(), dense.PointCount())
	}
	for i := 0; i < dense.PointCount(); i++ {
		dw, err := dense.WindowAt(i)
		if err != nil {
			t.Fatal(err)
		}
		sw, err := parsed.WindowAt(i)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(dw, sw) {
			t.Fatalf("point %d window mismatch", i)
		}
	}
	r, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(parsed), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{0, 100, 1<<20 + 50, 3<<20 + 7, int64(len(payload)) - 500} {
		n := 2000
		if off+int64(n) > int64(len(payload)) {
			n = len(payload) - int(off)
		}
		got := make([]byte, n)
		nr, err := r.ReadAt(got, off)
		if err != nil && err != io.EOF {
			t.Fatalf("off=%d: %v", off, err)
		}
		if nr != n || !bytes.Equal(got, payload[off:off+int64(n)]) {
			t.Fatalf("off=%d: mismatch", off)
		}
	}
}

func TestSparseWindowDeterminismAcrossWorkers(t *testing.T) {
	payload := makePayload(33, 2<<20)
	comp := gz(t, payload, BestSpeed)
	a, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(1<<20), WithSparseWindows(true), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	b, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(1<<20), WithSparseWindows(true), WithWorkers(4))
	if err != nil {
		t.Fatal(err)
	}
	ab, err := a.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	bb, err := b.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ab, bb) {
		t.Fatal("index bytes differ across workers")
	}
}

func TestSparseWindowPartialWindow(t *testing.T) {
	if err := (&Index{Spacing: 1024, WindowSize: 32768}).Validate(0, 0); err == nil {
		t.Fatal("expected Validate to reject spacing < window size")
	}
	payload := makePayload(35, 64<<10)
	comp := gz(t, payload, BestSpeed)
	ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(32768), WithSparseWindows(true))
	if err != nil {
		t.Fatal(err)
	}
	// Emulate a partial first window: window for point 1 holds only the last
	// 20000 bytes left-aligned (validStart = 12768).
	partial := payload[32768-20000 : 32768]
	ix.Points[1].Window = denseWindow(partial, 32768)
	used := []uint16{12768 + 5, 12768 + 19999, 30000}
	ix.Points[1].UsedWindow = used
	raw, err := ix.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ReadIndexBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	got, err := parsed.WindowAt(1)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != maxMatchOffset {
		t.Fatalf("partial window len %d != %d", len(got), maxMatchOffset)
	}
	for _, idx := range used {
		if got[idx] != ix.Points[1].Window[idx] {
			t.Fatalf("partial window[%d] = %d, want %d", idx, got[idx], ix.Points[1].Window[idx])
		}
	}
	r, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(parsed), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{32768, 35000, 50000} {
		got := make([]byte, 1000)
		if off+1000 > int64(len(payload)) {
			got = make([]byte, len(payload)-int(off))
		}
		nr, err := r.ReadAt(got, off)
		if err != nil && err != io.EOF {
			t.Fatalf("off=%d: %v", off, err)
		}
		if nr != len(got) || !bytes.Equal(got, payload[off:off+int64(len(got))]) {
			t.Fatalf("off=%d: mismatch", off)
		}
	}
}
