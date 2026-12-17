package gzip

import (
	"bytes"
	"compress/flate"
	stdgzip "compress/gzip"
	"errors"
	"io"
	"testing"
)

func TestOutBufPoolReusesSmallerHint(t *testing.T) {
	b := getOutBuf(1 << 20)
	if cap(b) < 1<<20 {
		t.Fatalf("cap %d < 1 MiB", cap(b))
	}
	putOutBuf(b)
	b2 := getOutBuf(512 << 10)
	if cap(b2) == 0 {
		t.Fatal("expected reused buffer")
	}
	putOutBuf(b2)
}

func TestEnsureCapRecyclesIntoPool(t *testing.T) {
	bw := &byteWriter{out: getOutBuf(64 << 10), maxOut: 0}
	bw.out = append(bw.out, make([]byte, 60<<10)...)
	bw.ensureCap(1 << 20)
	if cap(bw.out) < 60<<10+1<<20 {
		t.Fatalf("cap %d too small", cap(bw.out))
	}
	if len(bw.out) != 60<<10 {
		t.Fatalf("len %d changed", len(bw.out))
	}
}

func TestOutHintFor(t *testing.T) {
	for _, tc := range []struct{ target, want int }{
		{0, (1 << 20) + (1<<20)/4 + 64<<10},
		{2 << 20, (2 << 20) + (2<<20)/4 + 64<<10},
		{autoChunkMax, autoChunkMax + autoChunkMax/4 + 64<<10},
	} {
		if got := outHintFor(tc.target); got != tc.want {
			t.Errorf("outHintFor(%d) = %d, want %d", tc.target, got, tc.want)
		}
	}
}

func TestOutBufPoolRetainsPipelineWorkingSet(t *testing.T) {
	ReleaseBuffers()
	t.Cleanup(ReleaseBuffers)

	const size = 4 << 20
	const count = 50
	ptrs := make([]*byte, count)
	bufs := make([][]byte, count)
	for i := range bufs {
		bufs[i] = getOutBuf(size)
		ptrs[i] = &bufs[i][:1][0]
	}
	for _, b := range bufs {
		putOutBuf(b)
	}
	outFree.mu.Lock()
	retained := len(outFree.list)
	outFree.mu.Unlock()
	if retained != count {
		t.Fatalf("pool retained %d/%d buffers that were all in use at once", retained, count)
	}
	seen := make(map[*byte]bool, count)
	for i := 0; i < count; i++ {
		b := getOutBuf(size)
		if cap(b) < size {
			t.Fatalf("getOutBuf returned capacity %d", cap(b))
		}
		if !seen[&b[:1][0]] {
			seen[&b[:1][0]] = true
		}
	}
	for _, p := range ptrs {
		if !seen[p] {
			t.Fatalf("pooled buffer %p was not reused", p)
		}
	}
}

func rawDeflateStreamFromGzip(t *testing.T, data []byte, level int) []byte {
	t.Helper()
	gzBytes := gz(t, data, level)
	// Strip the 10-byte gzip header and 8-byte trailer to get raw deflate.
	return gzBytes[10 : len(gzBytes)-8]
}

func TestMaxOutGuardOvershootBounded(t *testing.T) {
	const maxOut = 1 << 20

	// Stored (incompressible) stream just past maxOut.
	stored := make([]byte, maxOut+100)
	x := uint32(0x1234567)
	for i := range stored {
		x = x*1664525 + 1013904223
		stored[i] = byte(x >> 24)
	}
	comp := rawDeflateStreamFromGzip(t, stored, 0)
	ch := decodeSegmentScratch(bytes.NewReader(comp), int64(len(comp)), 0, 0, 0, maxOut, marksNone, nil)
	if !errors.Is(ch.err, ErrTooLarge) {
		t.Fatalf("stored: err = %v, want ErrTooLarge", ch.err)
	}
	if len(ch.out) > maxOut+(1<<16) {
		t.Fatalf("stored: overshoot %d bytes exceeds one stored block", len(ch.out)-maxOut)
	}

	// Huffman literal stream just past maxOut: repeated single-byte literals
	// compress to a literal-only block, so the guard fires on literal count.
	inflated := bytes.Repeat([]byte("ab"), (maxOut/2)+200)
	comp = rawDeflateStreamFromGzip(t, inflated, flate.DefaultCompression)
	ch = decodeSegmentScratch(bytes.NewReader(comp), int64(len(comp)), 0, 0, 0, maxOut, marksNone, nil)
	if !errors.Is(ch.err, ErrTooLarge) {
		t.Fatalf("huffman: err = %v, want ErrTooLarge", ch.err)
	}
	if len(ch.out) > maxOut+256 {
		t.Fatalf("huffman: overshoot %d bytes exceeds 256-literal poll bound", len(ch.out)-maxOut)
	}
}

func TestBufferPoolLimit(t *testing.T) {
	payload := makePayload(44, 8<<20)
	half := len(payload) / 2
	members := append(gz(t, payload[:half], stdgzip.DefaultCompression), gz(t, payload[half:], stdgzip.DefaultCompression)...)
	inputs := map[string][]byte{
		"gzip":    gz(t, payload, stdgzip.DefaultCompression),
		"members": members,
		"bgzf":    makeBGZF(t, payload),
	}
	// decode runs every pooled path to completion: plain, multi-member and
	// BGZF reads, and BGZF index building (which validates each block). Plain
	// and truncated reads are not closed: draining to EOF or an error must
	// already return the buffers.
	decode := func() {
		t.Helper()
		for name, comp := range inputs {
			r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithChunkSize(256<<10))
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(r)
			if name != "gzip" {
				r.Close()
			}
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("decode %s: err=%v equal=%v", name, err, bytes.Equal(got, payload))
			}
		}
		// A stream-only source goes through the read-ahead buffer.
		sr, err := NewReaderWithOptions(readerOnly{bytes.NewReader(inputs["gzip"])}, WithWorkers(4), WithChunkSize(256<<10))
		if err != nil {
			t.Fatal(err)
		}
		if got, err := io.ReadAll(sr); err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("decode stream: err=%v", err)
		}
		sr.Close()
		cut := inputs["gzip"][:len(inputs["gzip"])/2]
		r, err := NewReaderWithOptions(bytes.NewReader(cut), WithWorkers(4), WithChunkSize(256<<10))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, r); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated: err=%v", err)
		}
		bgzf := inputs["bgzf"]
		if _, err := BuildIndex(bytes.NewReader(bgzf), int64(len(bgzf)), WithWorkers(4)); err != nil {
			t.Fatalf("BuildIndex bgzf: %v", err)
		}
	}
	// Other tests may hold pool buffers directly; only this test's must
	// come back.
	baseOut, baseSpans := outFree.out, spanFree.out
	// check asserts the pool invariants with no Reader open: every buffer
	// this test's decoding handed out came back, retained bytes match the shared budget, stay
	// within limit (-1: none) and never exceed each list's peak.
	check := func(when, name string, limit int64, empty bool) {
		t.Helper()
		outFree.mu.Lock()
		spanFree.mu.Lock()
		defer outFree.mu.Unlock()
		defer spanFree.mu.Unlock()
		n := int64(outFree.elems) + int64(spanFree.elems)*elemSize[markerSpan]()
		if n != budget.retained.Load() {
			t.Errorf("%s %s: %d bytes pooled, budget says %d", name, when, n, budget.retained.Load())
		}
		if (limit >= 0 && n > limit) || (empty && n != 0) {
			t.Errorf("%s %s: %d bytes pooled, limit %d, want empty %v", name, when, n, limit, empty)
		}
		if outFree.out != baseOut || spanFree.out != baseSpans {
			t.Errorf("%s %s: buffers not returned (out %d bytes, %d spans)", name, when, outFree.out-baseOut, spanFree.out-baseSpans)
		}
		if outFree.elems > outFree.peak || spanFree.elems > spanFree.peak {
			t.Errorf("%s %s: retained above peak (out %d/%d, spans %d/%d)", name, when,
				outFree.elems, outFree.peak, spanFree.elems, spanFree.peak)
		}
	}
	t.Cleanup(func() { SetBufferPoolLimit(-1) })
	for _, tc := range []struct {
		name  string
		limit int64 // cap in force after act; -1 for none
		empty bool  // act leaves the pools empty
		act   func()
	}{
		{"release", -1, true, ReleaseBuffers},
		{"limit-1MiB", 1 << 20, false, func() { SetBufferPoolLimit(1 << 20) }},
		{"limit-0", 0, true, func() { SetBufferPoolLimit(0) }},
		{"no-limit", -1, false, func() { SetBufferPoolLimit(-1) }},
	} {
		SetBufferPoolLimit(-1)
		decode()
		check("before act", tc.name, -1, false)
		if budget.retained.Load() <= 1<<20 {
			t.Fatalf("%s: decoding pooled only %d bytes", tc.name, budget.retained.Load())
		}
		tc.act()
		check("after act", tc.name, tc.limit, tc.empty)
		if tc.empty && tc.limit < 0 && (outFree.peak != baseOut || spanFree.peak != baseSpans) {
			t.Errorf("%s: peak not reset (out %d, spans %d)", tc.name, outFree.peak, spanFree.peak)
		}
		decode()
		check("after decode", tc.name, tc.limit, tc.limit == 0)
	}
}
