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
