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
