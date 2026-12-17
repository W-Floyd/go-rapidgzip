package gzip

import (
	"bytes"
	"compress/flate"
	stdgzip "compress/gzip"
	"io"
	"os"
	"runtime"
	"testing"
)

// TestWriteBenchFixture writes the benchmark payload compressed with
// compress/gzip DefaultCompression to $BENCH_FIXTURE_OUT so external tools
// (rapidgzip) can be benchmarked on identical input. Skipped when unset.
func TestWriteBenchFixture(t *testing.T) {
	out := os.Getenv("BENCH_FIXTURE_OUT")
	if out == "" {
		t.Skip("BENCH_FIXTURE_OUT not set")
	}
	payload := makePayload(1, 8<<20)
	var buf bytes.Buffer
	w, err := stdgzip.NewWriterLevel(&buf, stdgzip.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(out, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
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
