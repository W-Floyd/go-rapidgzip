// Command rgz is a small developer/test CLI for go-rapidgzip.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"time"

	gzip "github.com/W-Floyd/go-rapidgzip"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	var err error
	switch cmd {
	case "decode", "cat":
		err = runDecode(args)
	case "index":
		err = runIndex(args)
	case "read":
		err = runRead(args)
	case "info":
		err = runInfo(args)
	case "bench":
		err = runBench(args)
	case "-h", "-help", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "rgz: unknown command %q\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "rgz: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `usage: rgz <command> [flags] <file.gz> [index.gzidx]

commands:
  decode [-p workers] [-o out] [-no-crc] [-unsafe] [-multistream=false] [-chunk N] <file.gz>
  cat    [-p workers] [-no-crc] [-unsafe] <file.gz>
  index  [-spacing N] [-o out] <file.gz>
  read   [-i index] [-offset N] [-size N] <file.gz>
  info   <file.gz> [index.gzidx]
  bench  [-p workers] [-chunk N] <file.gz>
`)
}

func commonDecodeFlags(fs *flag.FlagSet) (workers, chunk *int, noCRC, noMultistream, unsafe *bool) {
	workers = fs.Int("p", runtime.GOMAXPROCS(0), "number of workers (1 = sequential)")
	chunk = fs.Int("chunk", 0, "target chunk size in bytes (0 = auto)")
	noCRC = fs.Bool("no-crc", false, "disable CRC verification")
	noMultistream = fs.Bool("no-multistream", false, "decode only the first gzip member")
	unsafe = fs.Bool("unsafe", false, "skip bounds checks in the inner decode loops (see WithUnsafeDecode)")
	return
}

func runDecode(args []string) error {
	return decodeTo(args, os.Stdout, "decode")
}

func decodeTo(args []string, defOut io.Writer, _ string) error {
	fs := flag.NewFlagSet("decode", flag.ContinueOnError)
	workers, chunk, noCRC, noMS, unsafe := commonDecodeFlags(fs)
	outPath := fs.String("o", "-", "output file (or - for stdout)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("missing input file")
	}
	f, err := os.Open(fs.Arg(0))
	if err != nil {
		return err
	}
	defer f.Close()
	opts := []gzip.Option{
		gzip.WithWorkers(*workers),
		gzip.WithChunkSize(*chunk),
		gzip.WithVerifyCRC(!*noCRC),
		gzip.WithMultistream(!*noMS),
		gzip.WithUnsafeDecode(*unsafe),
	}
	r, err := gzip.NewReaderWithOptions(f, opts...)
	if err != nil {
		return err
	}
	defer r.Close()
	if *outPath == "-" {
		_, err = io.Copy(defOut, r)
		return err
	}
	outf, err := os.Create(*outPath)
	if err != nil {
		return err
	}
	_, err = io.Copy(outf, r)
	return errors.Join(err, outf.Close())
}

func runIndex(args []string) error {
	fs := flag.NewFlagSet("index", flag.ContinueOnError)
	spacing := fs.Int("spacing", 1<<20, "uncompressed spacing between checkpoints")
	outPath := fs.String("o", "-", "output index file (or - for stdout)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("missing input file")
	}
	path := fs.Arg(0)
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	ix, err := gzip.BuildIndex(f, st.Size(), gzip.WithIndexSpacing(*spacing))
	if err != nil {
		return err
	}
	if *outPath == "-" {
		_, err = ix.WriteTo(os.Stdout)
		return err
	}
	return ix.WriteFile(*outPath)
}

func runRead(args []string) error {
	fs := flag.NewFlagSet("read", flag.ContinueOnError)
	idxPath := fs.String("i", "", "index file (default: <input>.gzidx, else build one)")
	off := fs.Int64("offset", 0, "uncompressed offset")
	size := fs.Int("size", 1<<20, "number of bytes to read (0 = to end)")
	workers := fs.Int("p", runtime.GOMAXPROCS(0), "worker count")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("missing input file")
	}
	path := fs.Arg(0)
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	ixPath := *idxPath
	if ixPath == "" {
		ixPath = path + ".gzidx"
		if _, err := os.Stat(ixPath); err != nil {
			ixPath = ""
		}
	}
	var ix *gzip.Index
	if ixPath != "" {
		ix, err = gzip.ReadIndexFile(ixPath)
		if err != nil {
			return err
		}
	} else {
		ix, err = gzip.BuildIndex(f, st.Size())
		if err != nil {
			return err
		}
	}
	r, err := gzip.NewReaderAt(f, st.Size(), gzip.WithIndex(ix), gzip.WithWorkers(*workers))
	if err != nil {
		return err
	}
	defer r.Close()
	n := *size
	if n <= 0 {
		if ix.UncompressedSize > *off {
			n = int(ix.UncompressedSize - *off)
		} else {
			n = 0
		}
	}
	buf := make([]byte, n)
	got, err := r.ReadAt(buf, *off)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	_, err = os.Stdout.Write(buf[:got])
	return err
}

func runInfo(args []string) error {
	if len(args) < 1 {
		return errors.New("missing input file")
	}
	path := args[0]
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	fmt.Printf("file: %s\ncompressed_size: %d\n", path, st.Size())
	r, err := gzip.NewReaderWithOptions(f, gzip.WithWorkers(1))
	if err != nil {
		return err
	}
	fmt.Printf("header: name=%q comment=%q os=%d\n", r.Name, r.Comment, r.OS)
	// Read just a little to report the first block's bytes.
	tmp := make([]byte, 64)
	n, _ := r.Read(tmp)
	_ = r.Close() // partial read; nothing to verify
	fmt.Printf("first_read: %d\n", n)
	ixPath := ""
	if len(args) > 1 {
		ixPath = args[1]
	} else {
		if _, err := os.Stat(path + ".gzidx"); err == nil {
			ixPath = path + ".gzidx"
		}
	}
	if ixPath != "" {
		ix, err := gzip.ReadIndexFile(ixPath)
		if err != nil {
			return err
		}
		fmt.Printf("index: %s\npoints: %d\nspacing: %d\nwindow_size: %d\nuncompressed_size: %d\n",
			ixPath, ix.PointCount(), ix.Spacing, ix.WindowSize, ix.UncompressedSize)
	}
	return nil
}

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	workers := fs.Int("p", runtime.GOMAXPROCS(0), "worker count")
	chunk := fs.Int("chunk", 0, "target chunk size (0 = auto)")
	unsafe := fs.Bool("unsafe", false, "skip bounds checks in the inner decode loops (see WithUnsafeDecode)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("missing input file")
	}
	path := fs.Arg(0)
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	start := time.Now()
	r, err := gzip.NewReaderWithOptions(f, gzip.WithWorkers(*workers), gzip.WithChunkSize(*chunk), gzip.WithUnsafeDecode(*unsafe))
	if err != nil {
		return err
	}
	n, err := io.Copy(io.Discard, r)
	if cerr := r.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	d := time.Since(start)
	fmt.Printf("decoded %d bytes in %v (%.1f MB/s, workers=%d)\n", n, d, float64(n)/d.Seconds()/1e6, *workers)
	return nil
}
