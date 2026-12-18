package gzip

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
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
		// A sparse window keeps the bytes a decode from its point reads; the
		// rest are zero.
		used := parsed.Points[i].UsedWindow
		if dw != nil && used == nil {
			t.Fatalf("point %d: no window usage read back", i)
		}
		keep := make([]bool, len(dw))
		for _, u := range used {
			keep[u] = true
		}
		for k := range dw {
			if want := dw[k] * b2u8(keep[k]); sw[k] != want {
				t.Fatalf("point %d window byte %d: %d, want %d", i, k, sw[k], want)
			}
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

// TestWindowDeterminism builds one stream's index on every capture path, worker
// count and chunk size: the bytes must not depend on how a decode split the
// stream, nor change when read back and written again.
func TestWindowDeterminism(t *testing.T) {
	// Text of a few letters: blocks of ~64 KiB, so many points, at chunk starts too.
	rng := rand.New(rand.NewSource(33))
	payload := make([]byte, 8<<20)
	for i := range payload {
		payload[i] = "abcdefghij \n"[rng.Intn(12)]
	}
	comp := gz(t, payload, DefaultCompression)
	size := int64(len(comp))
	for _, sparse := range []bool{false, true} {
		var ref []byte
		for _, w := range []int{1, 2, 4, 8} {
			for _, cs := range []int{0, 128 << 10, 1 << 20} {
				opts := []Option{WithIndexSpacing(64 << 10), WithSparseWindows(sparse), WithWorkers(w)}
				if cs > 0 {
					opts = append(opts, WithChunkSize(cs))
				}
				paths := map[string]func() (*Index, error){
					"BuildIndex": func() (*Index, error) { return BuildIndex(bytes.NewReader(comp), size, opts...) },
					"NewReaderAt": func() (*Index, error) {
						r, err := NewReaderAt(bytes.NewReader(comp), size, append(opts, WithKeepIndex(true))...)
						if err != nil {
							return nil, err
						}
						if _, err := io.Copy(io.Discard, r); err != nil {
							return nil, err
						}
						return r.Index()
					},
					"NewReader": func() (*Index, error) {
						r, err := NewReaderWithOptions(bytes.NewReader(comp), append(opts, WithKeepIndex(true))...)
						if err != nil {
							return nil, err
						}
						if _, err := io.Copy(io.Discard, r); err != nil {
							return nil, err
						}
						return r.Index()
					},
				}
				for name, build := range paths {
					ix, err := build()
					if err != nil {
						t.Fatalf("sparse=%v %s workers=%d chunk=%d: %v", sparse, name, w, cs, err)
					}
					b, err := ix.Bytes()
					if err != nil {
						t.Fatal(err)
					}
					if ref == nil {
						ref = b
						if len(ix.Points) < 20 {
							t.Fatalf("%d points, want many", len(ix.Points))
						}
					} else if !bytes.Equal(b, ref) {
						t.Fatalf("sparse=%v %s workers=%d chunk=%d: index bytes differ", sparse, name, w, cs)
					}
				}
			}
		}
		back, err := ReadIndexBytes(ref)
		if err != nil {
			t.Fatal(err)
		}
		if b, _ := back.Bytes(); !bytes.Equal(b, ref) {
			t.Fatalf("sparse=%v: written again, the index differs", sparse)
		}
	}
	// No compressed stream to compute window usage from.
	_, err := NewReaderWithOptions(io.MultiReader(bytes.NewReader(comp)), WithKeepIndex(true), WithSparseWindows(true))
	if !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("sparse capture from a plain io.Reader: %v, want ErrInvalidOptions", err)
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

func b2u8(b bool) byte {
	if b {
		return 1
	}
	return 0
}

// TestIndexWindowMagic: a window of plain text that starts like an encoded one
// reads back as itself, dense or sparse, whole or in place.
func TestIndexWindowMagic(t *testing.T) {
	for _, magic := range []string{windowMagicDeflate, windowMagicSparse} {
		for _, sparse := range []bool{false, true} {
			w := bytes.Repeat([]byte("x"), 32768)
			copy(w, magic)
			ix := &Index{CompressedSize: 100, UncompressedSize: 50000, Spacing: 32768, WindowSize: 32768, SparseWindows: sparse,
				Points: []Point{{CmpOffset: 0, UncmpOffset: 0}, {CmpOffset: 10, UncmpOffset: 40000, Window: w}}}
			b, err := ix.Bytes()
			if err != nil {
				t.Fatal(err)
			}
			back, err := ReadIndexBytes(b)
			if err != nil {
				t.Fatalf("%s sparse=%v: %v", magic, sparse, err)
			}
			if !bytes.Equal(back.Points[1].Window, w) {
				t.Fatalf("%s sparse=%v: the window reads back otherwise", magic, sparse)
			}
			lz, err := OpenIndex(bytes.NewReader(b), int64(len(b)))
			if err != nil {
				t.Fatal(err)
			}
			if p, err := lz.Point(1); err != nil || !bytes.Equal(p.Window, w) {
				t.Fatalf("%s sparse=%v: in place, the window reads back otherwise (%v)", magic, sparse, err)
			}
		}
	}
}
