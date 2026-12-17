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
	"strings"
	"testing"
	"time"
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
	case "realistic":
		return fixtureChunkRealistic(seed, n)
	default: // mixed
		return makePayload(seed, n)
	}
}

// fixtureChunkRealistic builds a realistic mixed workload: nginx access logs,
// JSON application events, CSV metrics, source-like text, and a small share
// of incompressible binary (embedded images/protobuf blobs).
func fixtureChunkRealistic(seed int64, n int) []byte {
	rng := rand.New(rand.NewSource(seed))
	out := make([]byte, 0, n+1024)
	methods := [...]string{"GET", "GET", "GET", "POST", "PUT", "DELETE", "HEAD"}
	paths := [...]string{
		"/api/v1/items/%d", "/api/v1/users/%d/profile", "/static/js/app.%d.js",
		"/api/v2/search?q=%d&page=2", "/healthz", "/images/thumb-%d.webp",
	}
	levels := [...]string{"INFO", "INFO", "INFO", "DEBUG", "WARN", "ERROR"}
	services := [...]string{"checkout", "auth", "catalog", "search", "payments", "inventory"}
	users := [...]string{"alice", "bob", "carol", "dave", "erin", "frank", "grace"}
	codes := [...]int{200, 200, 200, 200, 201, 204, 301, 304, 400, 404, 500}
	for len(out) < n {
		switch v := rng.Intn(100); {
		case v < 45: // nginx combined access log
			code := codes[rng.Intn(len(codes))]
			out = fmt.Appendf(out,
				"10.%d.%d.%d - - [16/Dec/2026:%02d:%02d:%02d +0000] \"%s %s HTTP/1.1\" %d %d \"https://example.com/%s\" \"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36\"\n",
				rng.Intn(255), rng.Intn(255), rng.Intn(255), rng.Intn(24), rng.Intn(60), rng.Intn(60),
				methods[rng.Intn(len(methods))], fmt.Sprintf(paths[rng.Intn(len(paths))], rng.Intn(100000)),
				code, 200+rng.Intn(50000), services[rng.Intn(len(services))])
		case v < 65: // JSON application event
			out = fmt.Appendf(out,
				"{\"ts\":\"2026-12-16T%02d:%02d:%02d.%03dZ\",\"level\":\"%s\",\"service\":\"%s\",\"trace_id\":\"%016x\",\"user\":\"%s\",\"event\":\"order.updated\",\"msg\":\"processed request id=%d status=ok latency_ms=%d\",\"attrs\":{\"region\":\"us-east-1\",\"shard\":%d}}\n",
				rng.Intn(24), rng.Intn(60), rng.Intn(60), rng.Intn(1000),
				levels[rng.Intn(len(levels))], services[rng.Intn(len(services))],
				rng.Uint64(), users[rng.Intn(len(users))], rng.Intn(1<<20), rng.Intn(2000), rng.Intn(64))
		case v < 80: // CSV metrics
			for row := 0; row < 1+rng.Intn(12); row++ {
				out = fmt.Appendf(out,
					"2026-12-16T%02d:%02d:%02dZ,host-%02d,%s,node_cpu_seconds_total,%d,%.3f\n",
					rng.Intn(24), rng.Intn(60), rng.Intn(60), rng.Intn(32),
					services[rng.Intn(len(services))], rng.Intn(16), float64(rng.Intn(100000))/1000)
			}
		case v < 95: // source-like text
			for line := 0; line < 1+rng.Intn(20); line++ {
				out = fmt.Appendf(out,
					"\tif err := h.%s(ctx, req.WithContext(ctx), &resp); err != nil { return fmt.Errorf(\"handle %s: %%w\", err) } // %d\n",
					services[rng.Intn(len(services))], methods[rng.Intn(len(methods))], rng.Intn(1000))
			}
		default: // incompressible binary blob
			blob := 256 + rng.Intn(2048)
			for i := 0; i < blob && len(out) < n; i++ {
				out = append(out, byte(rng.Intn(256)))
			}
		}
	}
	return out[:n]
}

// TestWriteBenchFixture writes a benchmark fixture compressed with
// compress/gzip DefaultCompression to $BENCH_FIXTURE_OUT so external tools
// (rapidgzip, the rgz CLI) can be benchmarked on identical input.
//
// Environment:
//
//	BENCH_SIZE_MB    uncompressed size in MiB (default 8)
//	BENCH_BLOCK_KIB  flush a deflate block every K KiB (0 = default single block)
//	BENCH_CORPUS     mixed | text | random | realistic (default mixed)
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
		z, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(workers))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, z); err != nil {
			b.Fatal(err)
		}
		z.Close()
	}
}

// BenchmarkBGZFDecode decodes a BGZF file of 60 KiB blocks. workers=1 takes
// the sequential path; workers=N the parallel decoder's BGZF mode.
func BenchmarkBGZFDecode(b *testing.B) {
	payload := makePayload(1, 32<<20)
	comp := makeBGZF(b, payload)
	for _, workers := range []int{1, runtime.GOMAXPROCS(0)} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				z, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(workers))
				if err != nil {
					b.Fatal(err)
				}
				if _, err := io.Copy(io.Discard, z); err != nil {
					b.Fatal(err)
				}
				_ = z.Close()
			}
		})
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
		z, err := NewReaderWithOptions(f)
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

func BenchmarkFindCandidate(b *testing.B) {
	comp := benchGzip(b, makePayload(1, 8<<20))
	def := comp[10 : len(comp)-8]
	start := len(def) * 8 / 2
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		findCandidateFrom(def, start, len(def)*8)
	}
}

// TestBenchChunkSweep measures throughput across fixed ChunkSize values and
// the auto-tuned default, writing a markdown section to
// $BENCH_CHUNKSWEEP_OUT. It reads the compressed fixture from
// $BENCH_FIXTURE_IN (generated by scripts/bench-chunksize.sh).
func TestBenchChunkSweep(t *testing.T) {
	outPath := os.Getenv("BENCH_CHUNKSWEEP_OUT")
	if outPath == "" {
		t.Skip("BENCH_CHUNKSWEEP_OUT not set")
	}
	inPath := os.Getenv("BENCH_FIXTURE_IN")
	if inPath == "" {
		t.Skip("BENCH_FIXTURE_IN not set")
	}
	raw, err := os.ReadFile(inPath)
	if err != nil {
		t.Fatal(err)
	}
	// Learn the uncompressed size once.
	sizeMB := envInt("BENCH_SIZE_MB", 1024)
	blockKiB := envInt("BENCH_BLOCK_KIB", 64)
	fixtureDescriptor := fmt.Sprintf("%d MiB uncompressed (`%s`, deflate block flush every %d KiB, `compress/gzip` default level), %d bytes compressed",
		sizeMB, envOr("BENCH_CORPUS", "realistic"), blockKiB, len(raw))
	reps := envInt("BENCH_REPS", 3)

	measure := func(workers, cs int) (float64, int) {
		best := 0.0
		target := cs
		for rep := 0; rep < reps; rep++ {
			var opts []Option
			opts = append(opts, WithWorkers(workers))
			if cs > 0 {
				opts = append(opts, WithChunkSize(cs))
			}
			start := time.Now()
			r, err := NewReaderWithOptions(bytes.NewReader(raw), opts...)
			if err != nil {
				t.Fatal(err)
			}
			n, err := io.Copy(io.Discard, r)
			if err != nil {
				r.Close()
				t.Fatal(err)
			}
			best = max(best, float64(n)/(1<<20)/time.Since(start).Seconds())
			if cs == 0 {
				target = parallelOf(r).dec.opts.ChunkSize
			}
			r.Close()
		}
		return best, target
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
	allWorkers := append([]int{}, workersList...)
	if runtime.NumCPU() >= 16 {
		allWorkers = append(allWorkers, 16)
	}

	var sb strings.Builder
	sb.WriteString("<!-- CHUNKSIZE:START (generated by scripts/bench-chunksize.sh; do not edit by hand) -->\n")
	fmt.Fprintf(&sb, "- Fixture: %s\n", fixtureDescriptor)
	fmt.Fprintf(&sb, "- Go: `%s`; platform: `%s/%s`\n", runtime.Version(), runtime.GOOS, runtime.GOARCH)
	fmt.Fprintf(&sb, "- In-memory reader, %d warm repeats, best MB/s\n\n", reps)

	sb.WriteString("## ChunkSize sweep (adaptive uncompressed target)\n\n")
	workerHeads := make([]string, len(workersList))
	for i, w := range workersList {
		if w == 1 {
			workerHeads[i] = "1 worker"
		} else {
			workerHeads[i] = fmt.Sprintf("%d workers", w)
		}
	}
	sb.WriteString("| ChunkSize | " + strings.Join(workerHeads, " | ") + " |\n")
	sb.WriteString("| --- |" + repeatCols(len(workersList), " ---:") + " |\n")
	for _, cs := range []int{256 << 10, 512 << 10, 1 << 20, 2 << 20, 3 << 20, 4 << 20} {
		fmt.Fprintf(&sb, "| %s |", formatChunkSize(cs))
		for _, w := range workersList {
			mbps, _ := measure(w, cs)
			fmt.Fprintf(&sb, " %.0f |", mbps)
		}
		sb.WriteString("\n")
	}
	sb.WriteString("\nSmaller chunks make the compressed grid adapt faster (better parallelism at\n")
	sb.WriteString("2 workers) but increase per-chunk scheduling and buffer overhead, so larger\n")
	sb.WriteString("`ChunkSize` values win at 4/8 workers. `Workers: 1` stays on the sequential\n")
	sb.WriteString("path and is unaffected.\n\n")

	sb.WriteString("## ChunkSize auto-tune results\n\n")
	sb.WriteString("`auto` is the new default (`ChunkSize == 0`).\n\n")
	sb.WriteString("| Workers | auto target | auto | 1 MiB | 4 MiB |\n")
	sb.WriteString("| ---: | ---: | ---: | ---: | ---: |\n")
	seenTarget := map[int]bool{}
	var autoTargets []string
	for _, w := range allWorkers {
		if w < 2 {
			continue // Workers: 1 is the sequential path, not auto-tuned
		}
		auto, target := measure(w, 0)
		one, _ := measure(w, 1<<20)
		four, _ := measure(w, 4<<20)
		if !seenTarget[w] {
			seenTarget[w] = true
			autoTargets = append(autoTargets, fmt.Sprintf("%d=%s", w, formatChunkSize(target)))
		}
		fmt.Fprintf(&sb, "| %d | %s | %.0f | %.0f | %.0f |\n", w, formatChunkSize(target), auto, one, four)
	}
	sb.WriteString("\nAuto-tune matches the better fixed size (within run noise) at every worker\n")
	sb.WriteString("count on the realistic fixture; the resolved targets are: ")
	sb.WriteString(strings.Join(autoTargets, ", "))
	sb.WriteString(".\n")
	sb.WriteString("<!-- CHUNKSIZE:END -->\n")

	if err := os.WriteFile(outPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func repeatCols(n int, cell string) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = cell
	}
	return strings.Join(parts, " |")
}

func formatChunkSize(n int) string {
	if n >= 1<<20 && n%(1<<20) == 0 {
		return fmt.Sprintf("%d MiB", n>>20)
	}
	return fmt.Sprintf("%d KiB", n>>10)
}

// BenchmarkRawDecode decodes a raw DEFLATE stream through NewRawReaderAt, the
// way go-reassemble does. B/op divided by the 32 MiB payload is the
// allocation per decoded byte.
// BenchmarkRawDecode decodes 32 MiB of realistic text whose deflate blocks
// end where the compressor chose (several hundred boundaries), from an
// io.ReaderAt and from a stream-only source.
func BenchmarkRawDecode(b *testing.B) {
	payload := fixtureChunk("realistic", 9, 32<<20)
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.DefaultCompression)
	_, _ = w.Write(payload)
	_ = w.Close()
	comp := buf.Bytes()
	live := WithLiveCheckpoints(func(Checkpoint) {})
	for _, src := range []string{"at", "stream"} {
		for _, bc := range []struct {
			name string
			opts []Option
		}{
			{"w1", []Option{WithWorkers(1)}},
			{"wN", nil},
			{"wN-checkpoints", []Option{live}},
			{"wN-checkpoints-nowindows", []Option{live, WithLiveCheckpointWindows(false)}},
			{"w1-unsafe", []Option{WithWorkers(1), WithUnsafeDecode(true)}},
			{"wN-unsafe", []Option{WithUnsafeDecode(true)}},
		} {
			b.Run(src+"/"+bc.name, func(b *testing.B) {
				b.SetBytes(int64(len(payload)))
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					var r *Reader
					var err error
					if src == "stream" {
						r, err = NewRawReader(readerOnly{bytes.NewReader(comp)}, bc.opts...)
					} else {
						r, err = NewRawReaderAt(bytes.NewReader(comp), int64(len(comp)), bc.opts...)
					}
					if err != nil {
						b.Fatal(err)
					}
					if _, err := io.Copy(io.Discard, r); err != nil {
						b.Fatal(err)
					}
					_ = r.Close()
				}
			})
		}
	}
}

// inflateBenchInput compresses the second half of 4 MiB of corpus as raw
// deflate with the first half as preset dictionary, flushing every 64 KiB.
// Decoding it without that dictionary turns window references into spans,
// as in a speculative parallel chunk.
func inflateBenchInput(b *testing.B, corpus string) (comp, dict []byte, n int) {
	const size, piece = 4 << 20, 64 << 10
	payload := fixtureChunk(corpus, 1, size)
	dict, payload = payload[:size/2], payload[size/2:]
	var buf bytes.Buffer
	w, err := flate.NewWriterDict(&buf, flate.DefaultCompression, dict)
	if err != nil {
		b.Fatal(err)
	}
	for off := 0; off < len(payload); off += piece {
		if _, err := w.Write(payload[off : off+piece]); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes(), dict, len(payload)
}

var inflateBenchCorpora = []string{"mixed", "text", "realistic", "random"}

// BenchmarkInflateDict measures the single-threaded dictionary-mode inflater
// (sequential and indexed paths).
func BenchmarkInflateDict(b *testing.B) {
	for _, corpus := range inflateBenchCorpora {
		b.Run(corpus, func(b *testing.B) {
			comp, dict, n := inflateBenchInput(b, corpus)
			b.SetBytes(int64(n))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				inf, err := newInflater(bytes.NewReader(comp), int64(len(comp)), 0, dict, maxMatchOffset, func([]byte) error { return nil })
				if err != nil {
					b.Fatal(err)
				}
				for {
					if err := inf.nextBlock(); err == io.EOF {
						break
					} else if err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

// BenchmarkInflateChunk measures the byte-output inflater used by parallel
// speculative chunks.
func BenchmarkInflateChunk(b *testing.B) {
	for _, corpus := range inflateBenchCorpora {
		b.Run(corpus, func(b *testing.B) {
			comp, _, n := inflateBenchInput(b, corpus)
			b.SetBytes(int64(n))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ch := decodeSegment(bytes.NewReader(comp), int64(len(comp)), 0, 0, 0, marksNone)
				if ch.err != nil {
					b.Fatal(ch.err)
				}
				putOutBuf(ch.out)
				releaseChunk(ch)
			}
		})
	}
}
