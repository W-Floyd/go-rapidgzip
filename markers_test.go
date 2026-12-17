package gzip

import "testing"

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

func TestOutHintForAutoUsesChunkSize(t *testing.T) {
	hint := outHintFor(0, true, 2<<20)
	want := (2 << 20) + (2<<20)/4 + 64<<10
	if hint != want {
		t.Fatalf("outHintFor auto = %d, want %d", hint, want)
	}
	if hint >= outHintFor(0, true, autoChunkMax) {
		t.Fatalf("auto hint at 2 MiB unexpectedly >= autoChunkMax hint")
	}
	if got := outHintFor(1<<20, false, 0); got != (1<<20)+(1<<20)/4+64<<10 {
		t.Fatalf("explicit hint = %d", got)
	}
}

func TestOutBufPoolRetainsPipelineWorkingSet(t *testing.T) {
	// Drain any existing pooled buffers to start from a clean slate.
	outFree.mu.Lock()
	outFree.list = nil
	outFree.bytes = 0
	outFree.mu.Unlock()
	t.Cleanup(func() {
		outFree.mu.Lock()
		outFree.list = nil
		outFree.bytes = 0
		outFree.mu.Unlock()
	})

	const size = 4 << 20
	const count = 50
	ptrs := make([]*byte, count)
	for i := 0; i < count; i++ {
		b := make([]byte, 0, size)
		ptrs[i] = &b[:1][0]
		putOutBuf(b)
	}
	outFree.mu.Lock()
	retained := len(outFree.list)
	outFree.mu.Unlock()
	if retained != count {
		t.Fatalf("pool retained %d/%d buffers within %d MiB budget", retained, count, maxOutFreeBytes>>20)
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
