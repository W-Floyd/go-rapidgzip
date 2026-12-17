// Package klauspost benchmarks go-rapidgzip against Klaus Post's gzip
// implementations (github.com/klauspost/compress/gzip and pgzip).
//
// It lives in its own module so the root go-rapidgzip module stays free of
// third-party dependencies.
package klauspost

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"math/rand"
	"os"
	"runtime"
	"testing"

	kgzip "github.com/klauspost/compress/gzip"
	"github.com/klauspost/pgzip"

	rapidgzip "github.com/W-Floyd/go-rapidgzip"
)

// makePayload mirrors the deterministic mixed payload generator in the root
// package's benchmarks, so every decoder sees byte-identical input.
func makePayload(seed int64, n int) []byte {
	rng := rand.New(rand.NewSource(seed))
	out := make([]byte, 0, n)
	words := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}
	for len(out) < n {
		switch rng.Intn(4) {
		case 0:
			out = append(out, byte(rng.Intn(256)))
		case 1, 2:
			out = append(out, words[rng.Intn(len(words))]...)
			out = append(out, ' ')
		case 3:
			c := byte('a' + rng.Intn(26))
			for i := 0; i < 1+rng.Intn(300); i++ {
				out = append(out, c)
			}
		}
	}
	return out[:n]
}

func benchData(b *testing.B) (payload, comp []byte) {
	b.Helper()
	payload = makePayload(1, 8<<20)
	var buf bytes.Buffer
	w, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := w.Write(payload); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	return payload, buf.Bytes()
}

func benchmarkDecode(b *testing.B, comp []byte, n int, open func(io.Reader) (io.ReadCloser, error)) {
	b.Helper()
	b.SetBytes(int64(n))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := open(bytes.NewReader(comp))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, r); err != nil {
			b.Fatal(err)
		}
		if err := r.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStdlibGzipDecode(b *testing.B) {
	payload, comp := benchData(b)
	benchmarkDecode(b, comp, len(payload), func(r io.Reader) (io.ReadCloser, error) {
		return gzip.NewReader(r)
	})
}

func BenchmarkKlauspostCompressGzipDecode(b *testing.B) {
	payload, comp := benchData(b)
	benchmarkDecode(b, comp, len(payload), func(r io.Reader) (io.ReadCloser, error) {
		return kgzip.NewReader(r)
	})
}

func BenchmarkKlauspostPGzipDecode(b *testing.B) {
	payload, comp := benchData(b)
	benchmarkDecode(b, comp, len(payload), func(r io.Reader) (io.ReadCloser, error) {
		return pgzip.NewReader(r)
	})
}

func BenchmarkRapidgzipSequentialDecode(b *testing.B) {
	payload, comp := benchData(b)
	benchmarkDecode(b, comp, len(payload), func(r io.Reader) (io.ReadCloser, error) {
		return rapidgzip.NewReaderWithOptions(r, rapidgzip.WithWorkers(1))
	})
}

func BenchmarkRapidgzipParallelDecode(b *testing.B) {
	payload, comp := benchData(b)
	workers := runtime.GOMAXPROCS(0)
	if workers > 4 {
		workers = 4
	}
	benchmarkDecode(b, comp, len(payload), func(r io.Reader) (io.ReadCloser, error) {
		return rapidgzip.NewReaderWithOptions(r, rapidgzip.WithWorkers(workers), rapidgzip.WithChunkSize(1<<20))
	})
}

// fixtureComp reads $BENCH_FIXTURE_IN, the multi-block fixture produced by
// TestWriteBenchFixture (64 MiB, 64 KiB deflate flushes).
func fixtureComp(b *testing.B) ([]byte, int) {
	b.Helper()
	path := os.Getenv("BENCH_FIXTURE_IN")
	if path == "" {
		b.Skip("BENCH_FIXTURE_IN not set")
	}
	comp, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	// Determine the uncompressed size once.
	r, err := rapidgzip.NewReaderWithOptions(bytes.NewReader(comp), rapidgzip.WithWorkers(1))
	if err != nil {
		b.Fatal(err)
	}
	n, err := io.Copy(io.Discard, r)
	if err != nil {
		b.Fatal(err)
	}
	r.Close()
	return comp, int(n)
}

// BenchmarkFixtureDecoders compares all four decoders on the same generated
// multi-block fixture used by scripts/bench-rapidgzip.sh.
func BenchmarkFixtureDecoders(b *testing.B) {
	comp, n := fixtureComp(b)
	workersList := []int{1, 2, 4, 8}
	if max := runtime.NumCPU(); max < 8 {
		workersList = workersList[:0]
		for _, w := range []int{1, 2, 4, 8} {
			if w <= max {
				workersList = append(workersList, w)
			}
		}
	}

	b.Run("stdlib", func(b *testing.B) {
		benchmarkDecode(b, comp, n, func(r io.Reader) (io.ReadCloser, error) {
			return gzip.NewReader(r)
		})
	})
	b.Run("klauspost/compress", func(b *testing.B) {
		benchmarkDecode(b, comp, n, func(r io.Reader) (io.ReadCloser, error) {
			return kgzip.NewReader(r)
		})
	})
	b.Run("klauspost/pgzip", func(b *testing.B) {
		benchmarkDecode(b, comp, n, func(r io.Reader) (io.ReadCloser, error) {
			return pgzip.NewReader(r)
		})
	})
	for _, w := range workersList {
		workers := w
		b.Run(fmt.Sprintf("rapidgzip/workers=%d", workers), func(b *testing.B) {
			benchmarkDecode(b, comp, n, func(r io.Reader) (io.ReadCloser, error) {
				return rapidgzip.NewReaderWithOptions(r,
					rapidgzip.WithWorkers(workers), rapidgzip.WithChunkSize(1<<20))
			})
		})
	}
}
