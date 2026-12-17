package gzip_test

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	gz "github.com/W-Floyd/go-rapidgzip"
)

// ExampleNewReader shows drop-in decoding of a gzip stream.
func ExampleNewReader() {
	var compressed bytes.Buffer
	w := gzip.NewWriter(&compressed)
	fmt.Fprint(w, "hello, gzip")
	w.Close()

	r, err := gz.NewReader(bytes.NewReader(compressed.Bytes()))
	if err != nil {
		panic(err)
	}
	defer r.Close()
	out, err := io.ReadAll(r)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(out))
	// Output: hello, gzip
}

// ExampleBuildIndex shows building a GZIDX v1 index and doing concurrent
// random-access reads.
func ExampleBuildIndex() {
	var compressed bytes.Buffer
	w := gzip.NewWriter(&compressed)
	payload := []byte(strings.Repeat("0123456789abcdef", 8192)) // 128 KiB
	w.Write(payload)
	w.Close()
	comp := compressed.Bytes()

	ix, err := gz.BuildIndex(bytes.NewReader(comp), int64(len(comp)), gz.WithIndexSpacing(32768))
	if err != nil {
		panic(err)
	}
	fmt.Println("points:", ix.PointCount(), "window:", ix.WindowSize)

	r, err := gz.NewReaderAt(bytes.NewReader(comp), int64(len(comp)), gz.WithIndex(ix))
	if err != nil {
		panic(err)
	}
	defer r.Close()

	var wg sync.WaitGroup
	var mu sync.Mutex
	got := make(map[int64]byte)
	for _, off := range []int64{0, 32768, 65536, int64(len(payload) - 1)} {
		wg.Add(1)
		go func(off int64) {
			defer wg.Done()
			b := make([]byte, 1)
			if _, err := r.ReadAt(b, off); err != nil {
				panic(err)
			}
			mu.Lock()
			got[off] = b[0]
			mu.Unlock()
		}(off)
	}
	wg.Wait()
	ok := true
	for off, b := range got {
		if b != payload[off] {
			ok = false
		}
	}
	fmt.Println("random access ok:", ok)
	// Checkpoints are only recorded at deflate block boundaries, so this
	// stream yields fewer points than spacing alone would suggest.
	// Output:
	// points: 3 window: 32768
	// random access ok: true
}

// ExampleHeader shows reading gzip header metadata.
func ExampleHeader() {
	var compressed bytes.Buffer
	w := gzip.NewWriter(&compressed)
	w.Name = "example.txt"
	w.Write([]byte("data"))
	w.Close()

	r, err := gz.NewReader(bytes.NewReader(compressed.Bytes()))
	if err != nil {
		panic(err)
	}
	defer r.Close()
	fmt.Println("name:", r.Name)
	// Output: name: example.txt
}

// Example_indexFile shows reading and writing index files.
func Example_indexFile() {
	var compressed bytes.Buffer
	w := gzip.NewWriter(&compressed)
	w.Write([]byte("some payload"))
	w.Close()
	comp := compressed.Bytes()

	ix, err := gz.BuildIndex(bytes.NewReader(comp), int64(len(comp)))
	if err != nil {
		panic(err)
	}
	tmp, err := os.CreateTemp("", "gzidx-*")
	if err != nil {
		panic(err)
	}
	name := tmp.Name()
	tmp.Close()
	defer os.Remove(name)

	if err := ix.WriteFile(name); err != nil {
		panic(err)
	}
	got, err := gz.ReadIndexFile(name)
	if err != nil {
		panic(err)
	}
	fmt.Println("points:", got.PointCount())
	// Output: points: 1
}
