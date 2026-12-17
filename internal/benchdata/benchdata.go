// Package benchdata generates the deterministic payloads and gzip fixtures
// shared by the tests and the benchmarks module.
package benchdata

import (
	"compress/gzip"
	"fmt"
	"io"
	"math/rand"
)

// Chunk builds deterministic payload bytes for the requested corpus:
// text, random, realistic or mixed (any other name).
func Chunk(corpus string, seed int64, n int) []byte {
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
		return Realistic(seed, n)
	default: // mixed
		return Mixed(seed, n)
	}
}

// Realistic builds a realistic mixed workload: nginx access logs,
// JSON application events, CSV metrics, source-like text, and a small share
// of incompressible binary (embedded images/protobuf blobs).
func Realistic(seed int64, n int) []byte {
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

// Mixed builds deterministic mixed compressible/incompressible data.
func Mixed(seed int64, n int) []byte {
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
			// Repeated run to exercise overlapping copies.
			c := byte('a' + rng.Intn(26))
			for i := 0; i < 1+rng.Intn(300); i++ {
				out = append(out, c)
			}
		}
	}
	return out[:n]
}

// WriteGzip writes size bytes of corpus to w as one gzip member at the default
// level, flushing a deflate block every block bytes (0: let the compressor
// choose). Each 1 MiB piece, or each block, gets its own seed.
func WriteGzip(w io.Writer, corpus string, size, block int) error {
	zw, err := gzip.NewWriterLevel(w, gzip.DefaultCompression)
	if err != nil {
		return err
	}
	piece := 1 << 20
	if block > 0 {
		piece = block
	}
	for i, written := 0, 0; written < size; i++ {
		n := min(piece, size-written)
		if _, err := zw.Write(Chunk(corpus, int64(i+1), n)); err != nil {
			return err
		}
		written += n
		if block > 0 {
			if err := zw.Flush(); err != nil {
				return err
			}
		}
	}
	return zw.Close()
}
