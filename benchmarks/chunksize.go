package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/W-Floyd/go-rapidgzip/internal/benchdata"
)

// runChunkSize runs the root package's TestBenchChunkSweep, which needs
// internals to report the auto-tuned target, and writes the CHUNKSIZE
// section.
func runChunkSize(root string, args []string) error {
	fs, out := newFlags("chunksize", root)
	sizeMiB := fs.Int("size", 1024, "fixture size in MiB of decoded output")
	blockKiB := fs.Int("block", 64, "flush a deflate block every N KiB (0: compressor's choice)")
	corpus := fs.String("corpus", "realistic", "fixture corpus: realistic, text, mixed or random")
	reps := fs.Int("reps", 3, "repeats per measurement; the best counts")
	fixturePath := fs.String("fixture", "", "existing gzip file to use instead of generating one")
	_ = fs.Parse(args)

	dir, err := os.MkdirTemp("", "go-rapidgzip-chunksize")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := *fixturePath
	if path == "" {
		if path, err = writeFixture(dir, *corpus, *sizeMiB, *blockKiB); err != nil {
			return err
		}
	}
	body := filepath.Join(dir, "chunksize.md")
	log.Printf("running TestBenchChunkSweep on %s", path)
	if _, err := goCmd(root, []string{
		"BENCH_FIXTURE_IN=" + path,
		"BENCH_CHUNKSWEEP_OUT=" + body,
		fmt.Sprintf("BENCH_SIZE_MB=%d", *sizeMiB),
		fmt.Sprintf("BENCH_BLOCK_KIB=%d", *blockKiB),
		"BENCH_CORPUS=" + *corpus,
		fmt.Sprintf("BENCH_REPS=%d", *reps),
	}, "test", "-count=1", "-timeout=0", "-run", "^TestBenchChunkSweep$", "."); err != nil {
		return err
	}
	text, err := os.ReadFile(body)
	if err != nil {
		return err
	}
	return writeSection(*out, "CHUNKSIZE", "chunksize", string(text))
}

// writeFixture writes a generated gzip fixture into dir and returns its path.
func writeFixture(dir, corpus string, sizeMiB, blockKiB int) (string, error) {
	path := filepath.Join(dir, fmt.Sprintf("%s-%dM-b%d.gz", corpus, sizeMiB, blockKiB))
	log.Printf("generating %s", filepath.Base(path))
	f, err := os.Create(path)
	if err != nil {
		return "", err
	}
	if err := benchdata.WriteGzip(f, corpus, sizeMiB<<20, blockKiB<<10); err != nil {
		_ = f.Close()
		return "", err
	}
	return path, f.Close()
}
