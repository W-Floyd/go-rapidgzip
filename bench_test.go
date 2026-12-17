package gzip

import (
	"bytes"
	"compress/flate"
	stdgzip "compress/gzip"
	"fmt"
	"io"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"testing"
)

func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return def
	}
	return n
}

// fixtureChunk builds deterministic payload bytes for the requested corpus.
func fixtureChunk(corpus string, seed int64, n int) []byte {
	switch corpus {
	case "text":
		out := make([]byte, 0, n)
		rng := rand.New(rand.NewSource(seed))
		levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
		for len(out) < n {
			out = append(out, fmt.Sprintf("2026-12-16T20:%02d:%02d %s request id=%d latency=%dms path=/api/v1/items/%d\n",
				rng.Intn(60), rng.Intn(60), levels[rng.Intn(len(levels))],
				rng.Intn(1<<20), rng.Intn(500), rng.Intn(10000))...)
		}
		return out[:n]
	case "random":
		out := make([]byte, n)
		rng := rand.New(rand.NewSource(seed))
		for i := range out {
			out[i] = byte(rng.Intn(256))
		}
		return out
	default: // mixed
		return makePayload(seed, n)
	}
}

// TestWriteBenchFixture writes a benchmark fixture compressed with
// compress/gzip DefaultCompression to $BENCH_FIXTURE_OUT so external tools
// (rapidgzip, the rgz CLI) can be benchmarked on identical input.
//
// Environment:
//
//	BENCH_SIZE_MB    uncompressed size in MiB (default 8)
//	BENCH_BLOCK_KIB  flush a deflate block every K KiB (0 = default single block)
//	BENCH_CORPUS     mixed | text | random (default mixed)
func TestWriteBenchFixture(t *testing.T) {
	out := os.Getenv("BENCH_FIXTURE_OUT")
	if out == "" {
		t.Skip("BENCH_FIXTURE_OUT not set")
	}
	sizeBytes := envInt("BENCH_SIZE_MB", 8) << 20
	blockBytes := envInt("BENCH_BLOCK_KIB", 0) << 10
	corpus := os.Getenv("BENCH_CORPUS")
	if corpus == "" {
		corpus = "mixed"
	}
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	w, err := stdgzip.NewWriterLevel(f, stdgzip.DefaultCompression)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	piece := 1 << 20
	if blockBytes > 0 {
		piece = blockBytes
	}
	written := 0
	for i := 0; written < sizeBytes; i++ {
		n := piece
		if remaining := sizeBytes - written; n > remaining {
			n = remaining
		}
		if _, err := w.Write(fixtureChunk(corpus, int64(i+1), n)); err != nil {
			w.Close()
			f.Close()
			t.Fatal(err)
		}
		written += n
		if blockBytes > 0 {
			if err := w.Flush(); err != nil {
				w.Close()
				f.Close()
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// BenchmarkFixtureFileDecode decodes $BENCH_FIXTURE_IN with the same fixture
// used by scripts/bench-rapidgzip.sh, sweeping worker counts.
func BenchmarkFixtureFileDecode(b *testing.B) {
	path := os.Getenv("BENCH_FIXTURE_IN")
	if path == "" {
		b.Skip("BENCH_FIXTURE_IN not set")
	}
	// One pass to learn the uncompressed size for throughput reporting.
	f, err := os.Open(path)
	if err != nil {
		b.Fatal(err)
	}
	r, err := NewReaderWithOptions(f, WithWorkers(1))
	if err != nil {
		f.Close()
		b.Fatal(err)
	}
	uncmp, err := io.Copy(io.Discard, r)
	r.Close()
	f.Close()
	if err != nil {
		b.Fatal(err)
	}
	workersList := []int{1, 2, 4, 8}
	if max := runtime.NumCPU(); max < 8 {
		workersList = workersList[:0]
		for _, w := range []int{1, 2, 4, 8} {
			if w <= max {
				workersList = append(workersList, w)
			}
		}
	}
	for _, workers := range workersList {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.SetBytes(uncmp)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				f, err := os.Open(path)
				if err != nil {
					b.Fatal(err)
				}
				z, err := NewReaderWithOptions(f, WithWorkers(workers))
				if err != nil {
					f.Close()
					b.Fatal(err)
				}
				if _, err := io.Copy(io.Discard, z); err != nil {
					z.Close()
					f.Close()
					b.Fatal(err)
				}
				z.Close()
				f.Close()
			}
		})
	}
}

func benchGzip(b *testing.B, data []byte) []byte {
	var buf bytes.Buffer
	w, err := stdgzip.NewWriterLevel(&buf, stdgzip.DefaultCompression)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes()
}

// BenchmarkStdlibGzipDecode is the compress/gzip baseline for the same
// payload and compression level as BenchmarkSequentialDecode.
func BenchmarkStdlibGzipDecode(b *testing.B) {
	payload := makePayload(1, 8<<20)
	comp := benchGzip(b, payload)
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		z, err := stdgzip.NewReader(bytes.NewReader(comp))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, z); err != nil {
			b.Fatal(err)
		}
		z.Close()
	}
}

// BenchmarkStdlibFlateDecode is the compress/flate (raw deflate) baseline
// for the same payload and compression level.
func BenchmarkStdlibFlateDecode(b *testing.B) {
	payload := makePayload(1, 8<<20)
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, flate.DefaultCompression)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := w.Write(payload); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	comp := buf.Bytes()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		z := flate.NewReader(bytes.NewReader(comp))
		if _, err := io.Copy(io.Discard, z); err != nil {
			b.Fatal(err)
		}
		z.Close()
	}
}

func BenchmarkSequentialDecode(b *testing.B) {
	payload := makePayload(1, 8<<20)
	comp := benchGzip(b, payload)
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		z, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(1))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, z); err != nil {
			b.Fatal(err)
		}
		z.Close()
	}
}

func BenchmarkParallelDecode(b *testing.B) {
	payload := makePayload(1, 8<<20)
	comp := benchGzip(b, payload)
	workers := runtime.GOMAXPROCS(0)
	if workers > 4 {
		workers = 4
	}
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		z, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(workers), WithChunkSize(1<<20))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, z); err != nil {
			b.Fatal(err)
		}
		z.Close()
	}
}

func BenchmarkIndexedReadAt(b *testing.B) {
	payload := makePayload(2, 8<<20)
	comp := benchGzip(b, payload)
	ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(256<<10))
	if err != nil {
		b.Fatal(err)
	}
	z, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(ix), WithWorkers(1), WithCacheSize(16<<20))
	if err != nil {
		b.Fatal(err)
	}
	defer z.Close()
	buf := make([]byte, 64<<10)
	b.SetBytes(int64(len(buf)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		off := int64((i * 7919) % (len(payload) - len(buf)))
		if _, err := z.ReadAt(buf, off); err != nil && err != io.EOF {
			b.Fatal(err)
		}
	}
}

// BenchmarkParallelDecodeFile exercises the file-backed ReaderAt path.
func BenchmarkParallelDecodeFile(b *testing.B) {
	payload := makePayload(3, 8<<20)
	comp := benchGzip(b, payload)
	f, err := os.CreateTemp(b.TempDir(), "bench-*.gz")
	if err != nil {
		b.Fatal(err)
	}
	if _, err := f.Write(comp); err != nil {
		b.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		z, err := NewReaderWithOptions(f, WithChunkSize(1<<20))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, z); err != nil {
			b.Fatal(err)
		}
		z.Close()
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			b.Fatal(err)
		}
	}
}
