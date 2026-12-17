package gzip

import (
	"bytes"
	"os"
	"testing"

	"github.com/W-Floyd/go-rapidgzip/internal/genunsafe"
)

func TestUnsafeLoopsGenerated(t *testing.T) {
	src, err := os.ReadFile("inflate.go")
	if err != nil {
		t.Fatal(err)
	}
	want, err := genunsafe.Generate(src)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile("inflate_unsafe.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("inflate_unsafe.go is stale: run go generate")
	}
}
