package main

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	kgzip "github.com/klauspost/compress/gzip"
	"github.com/klauspost/pgzip"

	rapidgzip "github.com/W-Floyd/go-rapidgzip"
)

//go:embed pydecode.py
var pyDecode []byte

type fixture struct {
	label, path string
	comp        []byte
	size        int64
}

// decoder decodes one fixture and reports the time it took.
type decoder struct {
	name, timing string
	workers      int
	run          func(f *fixture) (time.Duration, error)
}

func inProcess(name string, workers int, open func(io.Reader) (io.ReadCloser, error)) decoder {
	return decoder{name, "in-process", workers, func(f *fixture) (time.Duration, error) {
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

// cli times path with args and the fixture by wall clock, startup included.
func cli(name, path string, workers int, args ...string) decoder {
	return decoder{name, "CLI", workers, func(f *fixture) (time.Duration, error) {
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
	}}
}

// pyLibs maps the shim's library names to the package uvx installs.
var pyLibs = []struct{ lib, pkg, name string }{
	{"zlib", "", "Python gzip (its zlib)"},
	{"zlib-ng", "zlib-ng", "zlib-ng"},
	{"isal", "isal", "ISA-L igzip"},
	{"rapidgzip", "rapidgzip", "rapidgzip"},
}

// shim times one decode in the Python shim, which reports the decode alone.
func shim(script, name, lib, pkg string, workers int) decoder {
	return decoder{name, "in-process (Python)", workers, func(f *fixture) (time.Duration, error) {
		out, err := uvx(pkg, script, lib, strconv.Itoa(workers), f.path).Output()
		if err != nil {
			return 0, fmt.Errorf("%v: %s", err, stderrOf(err))
		}
		s, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
		return time.Duration(s * float64(time.Second)), err
	}}
}

func uvx(pkg string, args ...string) *exec.Cmd {
	a := []string{"--quiet"}
	if pkg != "" {
		a = append(a, "--with", pkg)
	}
	return exec.Command("uvx", append(append(a, "python"), args...)...)
}

func stderrOf(err error) string {
	if ee, ok := err.(*exec.ExitError); ok {
		return string(bytes.TrimSpace(ee.Stderr))
	}
	return ""
}

func parseWorkers(s string) ([]int, error) {
	var ws []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n < 1 {
			return nil, fmt.Errorf("bad worker count %q", f)
		}
		ws = append(ws, n)
	}
	return ws, nil
}

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, " ") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

// runDecoders compares go-rapidgzip with the fastest gzip decoders available
// and writes the DECODERS section. Go decoders run in-process on the
// compressed bytes in memory; native CLIs on PATH are timed by wall clock to
// /dev/null, startup included (about a millisecond), with rgz among them as a
// like-for-like reference; Python libraries run in a shim under uvx that
// times the decode alone. Each decoder decodes each fixture -runs times,
// interleaved; the best time counts.
func runDecoders(root string, args []string) error {
	fs, out := newFlags("decoders", root)
	runs := fs.Int("runs", 5, "interleaved runs per decoder and fixture; the best counts")
	workerList := fs.String("workers", "1,4", "comma-separated worker counts for the parallel decoders")
	sizeMiB := fs.Int("size", 64, "generated fixture size in MiB of decoded output")
	corpora := fs.String("corpora", "realistic,text,mixed,random", "comma-separated corpora to generate")
	blockKiB := fs.Int("block", 0, "flush a deflate block every N KiB in generated fixtures (0: compressor's choice)")
	zlib6 := fs.Bool("zlib6", true, "add realistic recompressed by the system gzip -6")
	noPython := fs.Bool("no-python", false, "skip the Python libraries")
	var extra listFlag
	fs.Var(&extra, "fixture", "extra fixture as label=path (repeatable)")
	_ = fs.Parse(args)
	workers, err := parseWorkers(*workerList)
	if err != nil {
		return err
	}

	dir, err := os.MkdirTemp("", "go-rapidgzip-decoders")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	var specs [][2]string // label, path
	for _, c := range strings.Split(*corpora, ",") {
		if c = strings.TrimSpace(c); c == "" {
			continue
		}
		path, err := writeFixture(dir, c, *sizeMiB, *blockKiB)
		if err != nil {
			return err
		}
		specs = append(specs, [2]string{c, path})
		if c == "realistic" && *zlib6 {
			z := filepath.Join(dir, "zlib-6.gz")
			cmd := exec.Command("sh", "-c", `gzip -dc "$1" | gzip -6 -c > "$2"`, "sh", path, z)
			if err := cmd.Run(); err != nil {
				return fmt.Errorf("recompressing with gzip -6: %w", err)
			}
			specs = append([][2]string{{"zlib-6", z}}, specs...)
		}
	}
	for _, e := range extra {
		label, path, ok := strings.Cut(e, "=")
		if !ok {
			return fmt.Errorf("-fixture %q is not label=path", e)
		}
		specs = append(specs, [2]string{label, path})
	}
	var fixtures []*fixture
	for _, s := range specs {
		comp, err := os.ReadFile(s[1])
		if err != nil {
			return err
		}
		r, err := gzip.NewReader(bytes.NewReader(comp))
		if err != nil {
			return fmt.Errorf("%s: %w", s[1], err)
		}
		n, err := io.Copy(io.Discard, r)
		if err != nil {
			return fmt.Errorf("%s: %w", s[1], err)
		}
		fixtures = append(fixtures, &fixture{s[0], s[1], comp, n})
	}

	rgz := filepath.Join(dir, "rgz")
	if _, err := goCmd(root, nil, "build", "-o", rgz, "./cmd/rgz"); err != nil {
		return err
	}
	decoders := []decoder{
		inProcess("compress/gzip", 1, func(r io.Reader) (io.ReadCloser, error) { return gzip.NewReader(r) }),
		inProcess("klauspost/compress/gzip", 1, func(r io.Reader) (io.ReadCloser, error) { return kgzip.NewReader(r) }),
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
		if path, err := exec.LookPath(c.name); err == nil {
			decoders = append(decoders, cli(c.name+" "+strings.Join(c.args, " "), path, 1, c.args...))
		} else {
			log.Printf("skipping %s: not on PATH", c.name)
		}
	}
	var pyScript string
	if !*noPython {
		if _, err := exec.LookPath("uvx"); err != nil {
			log.Printf("skipping Python libraries: uvx not on PATH")
		} else {
			pyScript = filepath.Join(dir, "pydecode.py")
			if err := os.WriteFile(pyScript, pyDecode, 0o644); err != nil {
				return err
			}
		}
	}
	pyOK := map[string]bool{}
	for _, p := range pyLibs {
		if pyScript == "" {
			break
		}
		if out, err := uvx(p.pkg, pyScript, p.lib, "probe").CombinedOutput(); err != nil {
			log.Printf("skipping %s: %v %s", p.name, err, bytes.TrimSpace(out))
			continue
		}
		pyOK[p.lib] = true
		if p.lib != "rapidgzip" {
			decoders = append(decoders, shim(pyScript, p.name, p.lib, p.pkg, 1))
		}
	}
	rapidgzipCLI, _ := exec.LookPath("rapidgzip")
	for _, w := range workers {
		ws := strconv.Itoa(w)
		decoders = append(decoders,
			inProcess("go-rapidgzip", w, rapid(w, false)),
			inProcess("go-rapidgzip, unsafe", w, rapid(w, true)),
			cli("rgz decode", rgz, w, "decode", "-p", ws, "-o", "/dev/null"))
		if w > 1 {
			decoders = append(decoders, inProcess("klauspost/pgzip", w, func(r io.Reader) (io.ReadCloser, error) {
				return pgzip.NewReaderN(r, 1<<20, w)
			}))
		}
		if pyOK["rapidgzip"] {
			decoders = append(decoders, shim(pyScript, "rapidgzip", "rapidgzip", "rapidgzip", w))
		}
		if rapidgzipCLI != "" {
			decoders = append(decoders, cli("rapidgzip -d", rapidgzipCLI, w, "-d", "-c", "-P", ws))
		}
	}

	best := map[string]time.Duration{}
	failed := map[string]bool{}
	key := func(d decoder, f *fixture) string { return fmt.Sprintf("%s\x00%d\x00%s", d.name, d.workers, f.label) }
	for round := 1; round <= *runs; round++ {
		for _, f := range fixtures {
			for _, d := range decoders {
				k := key(d, f)
				if failed[k] {
					continue
				}
				t, err := d.run(f)
				if err != nil {
					failed[k] = true
					log.Printf("%s (%d workers) on %s: %v", d.name, d.workers, f.label, err)
					continue
				}
				if b, ok := best[k]; !ok || t < b {
					best[k] = t
				}
			}
		}
		log.Printf("round %d/%d done", round, *runs)
	}

	var b strings.Builder
	var desc []string
	for _, f := range fixtures {
		desc = append(desc, fmt.Sprintf("`%s` %d MiB (%d bytes compressed)", f.label, f.size>>20, len(f.comp)))
	}
	fmt.Fprintf(&b, "- Platform: `%s/%s`, %s, `%s`\n", runtime.GOOS, runtime.GOARCH, cpuName(), runtime.Version())
	fmt.Fprintf(&b, "- Fixtures: %s. Generated ones come from `compress/gzip` at its default level; `zlib-6` is `realistic` recompressed by the system `gzip -6`.\n", strings.Join(desc, "; "))
	fmt.Fprintf(&b, "- Best of %d interleaved runs, warm page cache; MB/s of decoded output.\n", *runs)
	b.WriteString("- Timing: in-process = Go decoder on the compressed bytes in memory; in-process (Python) = streaming decode timed inside the interpreter; CLI = wall clock to /dev/null, startup included.\n\n")
	b.WriteString("| decoder | workers | timing |")
	for _, f := range fixtures {
		fmt.Fprintf(&b, " %s |", f.label)
	}
	b.WriteString("\n| --- | ---: | --- |" + strings.Repeat(" ---: |", len(fixtures)) + "\n")
	for _, d := range decoders {
		fmt.Fprintf(&b, "| %s | %d | %s |", d.name, d.workers, d.timing)
		for _, f := range fixtures {
			if t, ok := best[key(d, f)]; ok {
				fmt.Fprintf(&b, " %.0f |", float64(f.size)/t.Seconds()/1e6)
			} else {
				b.WriteString(" failed |")
			}
		}
		b.WriteString("\n")
	}
	return writeSection(*out, "DECODERS", "decoders", b.String())
}
