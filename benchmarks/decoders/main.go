// Command decoders compares go-rapidgzip with the fastest gzip decoders
// available and writes the DECODERS section of BENCHMARKS.md. It is run by
// scripts/bench-decoders.sh, which generates the fixtures.
//
// Go decoders run in-process on the compressed bytes in memory, decoding to
// io.Discard. Native CLIs found on PATH are timed by wall clock to /dev/null,
// startup included (about a millisecond); rgz is among them as a like-for-like
// reference. Each decoder decodes each fixture -runs times, interleaved; the
// best time counts.
//
// It lives in its own module so the root module stays free of third-party
// dependencies.
package main

import (
	"bytes"
	"compress/gzip"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	kgzip "github.com/klauspost/compress/gzip"
	"github.com/klauspost/pgzip"

	rapidgzip "github.com/W-Floyd/go-rapidgzip"
)

type fixture struct {
	label, path string
	comp        []byte
	size        int64
}

type decoder struct {
	name, timing string
	run          func(f *fixture) (time.Duration, error)
}

func inProcess(name string, open func(io.Reader) (io.ReadCloser, error)) decoder {
	return decoder{name, "in-process", func(f *fixture) (time.Duration, error) {
		start := time.Now()
		r, err := open(bytes.NewReader(f.comp))
		if err != nil {
			return 0, err
		}
		n, err := io.Copy(io.Discard, r)
		if cerr := r.Close(); err == nil {
			err = cerr
		}
		if err == nil && n != f.size {
			err = fmt.Errorf("decoded %d bytes, want %d", n, f.size)
		}
		return time.Since(start), err
	}}
}

func rapid(workers int, unsafe bool) func(io.Reader) (io.ReadCloser, error) {
	return func(r io.Reader) (io.ReadCloser, error) {
		return rapidgzip.NewReaderWithOptions(r, rapidgzip.WithWorkers(workers), rapidgzip.WithUnsafeDecode(unsafe))
	}
}

// command times a CLI on PATH, or returns ok false when it is missing.
func command(name string, args ...string) (decoder, bool) {
	path, err := exec.LookPath(name)
	if err != nil {
		return decoder{}, false
	}
	return decoder{name + " " + strings.Join(args, " "), "CLI", func(f *fixture) (time.Duration, error) {
		cmd := exec.Command(path, append(args, f.path)...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		start := time.Now()
		err := cmd.Run()
		d := time.Since(start)
		if err != nil {
			err = fmt.Errorf("%v: %s", err, bytes.TrimSpace(stderr.Bytes()))
		}
		return d, err
	}}, true
}

func main() {
	runs := flag.Int("runs", 5, "interleaved runs per decoder and fixture; the best counts")
	workers := flag.Int("workers", 4, "workers for the parallel decoders")
	rgz := flag.String("rgz", "", "path to an rgz binary, timed as a CLI (optional)")
	out := flag.String("o", "BENCHMARKS.md", "markdown file whose DECODERS section is replaced")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: decoders [flags] label=file.gz ...")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}

	var fixtures []*fixture
	for _, arg := range flag.Args() {
		label, path, ok := strings.Cut(arg, "=")
		if !ok {
			log.Fatalf("argument %q is not label=path", arg)
		}
		comp, err := os.ReadFile(path)
		if err != nil {
			log.Fatal(err)
		}
		r, err := gzip.NewReader(bytes.NewReader(comp))
		if err != nil {
			log.Fatalf("%s: %v", path, err)
		}
		n, err := io.Copy(io.Discard, r)
		if err != nil {
			log.Fatalf("%s: %v", path, err)
		}
		fixtures = append(fixtures, &fixture{label, path, comp, n})
	}

	w := *workers
	single := []decoder{
		inProcess("compress/gzip", func(r io.Reader) (io.ReadCloser, error) { return gzip.NewReader(r) }),
		inProcess("klauspost/compress/gzip", func(r io.Reader) (io.ReadCloser, error) { return kgzip.NewReader(r) }),
		inProcess("go-rapidgzip, 1 worker", rapid(1, false)),
		inProcess("go-rapidgzip, 1 worker, unsafe", rapid(1, true)),
	}
	parallel := []decoder{
		inProcess(fmt.Sprintf("klauspost/pgzip, %d blocks", w), func(r io.Reader) (io.ReadCloser, error) {
			return pgzip.NewReaderN(r, 1<<20, w)
		}),
		inProcess(fmt.Sprintf("go-rapidgzip, %d workers", w), rapid(w, false)),
		inProcess(fmt.Sprintf("go-rapidgzip, %d workers, unsafe", w), rapid(w, true)),
	}
	for _, c := range []struct {
		name string
		args []string
	}{
		{"gzip", []string{"-dc"}},
		{"libdeflate-gunzip", []string{"-c"}},
		{"igzip", []string{"-dc"}},
		{"pigz", []string{"-dc"}},
	} {
		if d, ok := command(c.name, c.args...); ok {
			single = append(single, d)
		}
	}
	if d, ok := command("rapidgzip", "-d", "-c", "-P", "1"); ok {
		single = append(single, d)
	}
	if d, ok := command("rapidgzip", "-d", "-c", "-P", fmt.Sprint(w)); ok {
		parallel = append(parallel, d)
	}
	if *rgz != "" {
		for _, p := range []int{1, w} {
			d, ok := command(*rgz, "decode", "-p", fmt.Sprint(p), "-o", "/dev/null")
			if !ok {
				log.Fatalf("rgz binary %q not found", *rgz)
			}
			d.name = fmt.Sprintf("rgz decode -p %d", p)
			if p == 1 {
				single = append(single, d)
			} else {
				parallel = append(parallel, d)
			}
		}
	}

	best := map[string]time.Duration{}
	failed := map[string]error{}
	key := func(d decoder, f *fixture) string { return d.name + "\x00" + f.label }
	all := append(append([]decoder{}, single...), parallel...)
	for round := 1; round <= *runs; round++ {
		for _, f := range fixtures {
			for _, d := range all {
				k := key(d, f)
				if failed[k] != nil {
					continue
				}
				t, err := d.run(f)
				if err != nil {
					failed[k] = err
					log.Printf("%s on %s: %v", d.name, f.label, err)
					continue
				}
				if b, ok := best[k]; !ok || t < b {
					best[k] = t
				}
			}
		}
		log.Printf("round %d/%d done", round, *runs)
	}

	table := func(ds []decoder) string {
		var b strings.Builder
		b.WriteString("| decoder | timing |")
		for _, f := range fixtures {
			fmt.Fprintf(&b, " %s |", f.label)
		}
		b.WriteString("\n| --- | --- |" + strings.Repeat(" ---: |", len(fixtures)) + "\n")
		for _, d := range ds {
			fmt.Fprintf(&b, "| %s | %s |", d.name, d.timing)
			for _, f := range fixtures {
				if t, ok := best[key(d, f)]; ok {
					fmt.Fprintf(&b, " %.0f |", float64(f.size)/t.Seconds()/1e6)
				} else {
					b.WriteString(" failed |")
				}
			}
			b.WriteString("\n")
		}
		return b.String()
	}
	var desc []string
	for _, f := range fixtures {
		desc = append(desc, fmt.Sprintf("`%s` %d MiB (%d bytes compressed)", f.label, f.size>>20, len(f.comp)))
	}
	section := fmt.Sprintf(`<!-- DECODERS:START (generated by scripts/bench-decoders.sh; do not edit by hand) -->
- Platform: `+"`%s/%s`, `%s`"+`
- Fixtures: %s. `+"`zlib-6`"+` is `+"`realistic`"+` recompressed by the system `+"`gzip -6`"+`; the others come from `+"`compress/gzip`"+` at its default level.
- Best of %d interleaved runs, warm page cache; MB/s of decoded output.
- Timing: in-process = Go decoder on the compressed bytes in memory; CLI = wall clock to /dev/null, startup included.

**Single-threaded** (MB/s):

%s
**%d workers** (MB/s):

%s<!-- DECODERS:END -->`, runtime.GOOS, runtime.GOARCH, runtime.Version(), strings.Join(desc, "; "), *runs, table(single), w, table(parallel))

	text, err := os.ReadFile(*out)
	if err != nil && !os.IsNotExist(err) {
		log.Fatal(err)
	}
	doc := string(text)
	const start, end = "<!-- DECODERS:START", "<!-- DECODERS:END -->"
	if i, j := strings.Index(doc, start), strings.Index(doc, end); i >= 0 && j > i {
		doc = doc[:i] + section + doc[j+len(end):]
	} else {
		doc = strings.TrimRight(doc, "\n") + "\n\n" + section + "\n"
	}
	if err := os.WriteFile(*out, []byte(doc), 0o644); err != nil {
		log.Fatal(err)
	}
	fmt.Println(section)
}
