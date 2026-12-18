package gzip

import (
	"bytes"
	"compress/flate"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The tests in this file run the decoder against the test vectors of the
// standard library's compress/flate and compress/gzip, parsed from the
// installed Go source tree so new upstream vectors are picked up without
// copying them here.

var goroot = sync.OnceValue(func() string {
	out, err := exec.Command("go", "env", "GOROOT").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
})

func stdlibFile(t *testing.T, rel string) string {
	t.Helper()
	root := goroot()
	if root == "" {
		t.Skip("GOROOT unknown")
	}
	p := filepath.Join(root, "src", "compress", rel)
	if _, err := os.Stat(p); err != nil {
		t.Skipf("stdlib source not installed: %v", err)
	}
	return p
}

// stdlibTable evaluates the composite literal assigned to name in a stdlib
// test file. Each row is returned as its fields in order; keyed fields are
// returned by key.
func stdlibTable(t *testing.T, rel, name string) []map[string]any {
	t.Helper()
	path := stdlibFile(t, rel)
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var lit *ast.CompositeLit
	ast.Inspect(f, func(n ast.Node) bool {
		if lit != nil {
			return false
		}
		var names []*ast.Ident
		var vals []ast.Expr
		switch n := n.(type) {
		case *ast.ValueSpec:
			names, vals = n.Names, n.Values
		case *ast.AssignStmt:
			for _, l := range n.Lhs {
				if id, ok := l.(*ast.Ident); ok {
					names = append(names, id)
				}
			}
			vals = n.Rhs
		}
		for i, id := range names {
			if id.Name == name && i < len(vals) {
				lit, _ = vals[i].(*ast.CompositeLit)
			}
		}
		return true
	})
	if lit == nil {
		t.Fatalf("%s: no table %s", rel, name)
	}
	var fields []string
	if at, ok := lit.Type.(*ast.ArrayType); ok {
		if st, ok := at.Elt.(*ast.StructType); ok {
			for _, fl := range st.Fields.List {
				for _, n := range fl.Names {
					fields = append(fields, n.Name)
				}
			}
		} else if id, ok := at.Elt.(*ast.Ident); ok {
			ast.Inspect(f, func(n ast.Node) bool {
				if ts, ok := n.(*ast.TypeSpec); ok && ts.Name.Name == id.Name {
					for _, fl := range ts.Type.(*ast.StructType).Fields.List {
						for _, n := range fl.Names {
							fields = append(fields, n.Name)
						}
					}
				}
				return true
			})
		}
	}
	consts := pkgConsts(t, filepath.Dir(path))
	var rows []map[string]any
	for _, e := range lit.Elts {
		row := map[string]any{}
		for i, fe := range e.(*ast.CompositeLit).Elts {
			if kv, ok := fe.(*ast.KeyValueExpr); ok {
				row[kv.Key.(*ast.Ident).Name] = evalLit(t, consts, kv.Value)
			} else {
				row[fields[i]] = evalLit(t, consts, fe)
			}
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		t.Fatalf("%s: table %s is empty", rel, name)
	}
	return rows
}

// pkgConsts maps the literal-valued constants of the package in dir.
func pkgConsts(t *testing.T, dir string) map[string]ast.Expr {
	t.Helper()
	m := map[string]ast.Expr{}
	files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.CONST {
				for _, sp := range g.Specs {
					vs := sp.(*ast.ValueSpec)
					for i, n := range vs.Names {
						if i < len(vs.Values) {
							if bl, ok := vs.Values[i].(*ast.BasicLit); ok {
								m[n.Name] = bl
							}
						}
					}
				}
			}
		}
	}
	return m
}

// evalLit evaluates the constant expressions the stdlib tables use.
func evalLit(t *testing.T, consts map[string]ast.Expr, e ast.Expr) any {
	t.Helper()
	switch e := e.(type) {
	case *ast.BasicLit:
		switch e.Kind {
		case token.STRING:
			s, err := strconv.Unquote(e.Value)
			if err != nil {
				t.Fatal(err)
			}
			return s
		case token.INT, token.CHAR:
			if e.Kind == token.CHAR {
				r, _, _, err := strconv.UnquoteChar(e.Value[1:len(e.Value)-1], '\'')
				if err != nil {
					t.Fatal(err)
				}
				return int64(r)
			}
			v, err := strconv.ParseInt(e.Value, 0, 64)
			if err != nil {
				t.Fatal(err)
			}
			return v
		}
	case *ast.BinaryExpr:
		if e.Op == token.ADD {
			return evalLit(t, consts, e.X).(string) + evalLit(t, consts, e.Y).(string)
		}
	case *ast.CompositeLit: // []byte{...}
		b := make([]byte, 0, len(e.Elts))
		for _, x := range e.Elts {
			b = append(b, byte(evalLit(t, consts, x).(int64)))
		}
		return b
	case *ast.CallExpr: // []byte("...")
		if len(e.Args) == 1 {
			return []byte(evalLit(t, consts, e.Args[0]).(string))
		}
	case *ast.Ident:
		switch e.Name {
		case "nil":
			return nil
		case "ErrChecksum":
			return ErrChecksum
		case "ErrHeader":
			return ErrHeader
		}
		if v, ok := consts[e.Name]; ok {
			return evalLit(t, consts, v)
		}
	case *ast.SelectorExpr:
		if x, ok := e.X.(*ast.Ident); ok && x.Name == "io" && e.Sel.Name == "ErrUnexpectedEOF" {
			return io.ErrUnexpectedEOF
		}
	}
	t.Fatalf("unsupported expression %T %v in stdlib table", e, e)
	return nil
}

// decodePath opens comp through one of the decoder's entry points.
type decodePath struct {
	name string
	open func(comp []byte, opts ...Option) (*Reader, error)
}

var gzipPaths = []decodePath{
	{"stream", func(b []byte, o ...Option) (*Reader, error) {
		return NewReaderWithOptions(readerOnly{bytes.NewReader(b)}, o...)
	}},
	{"seekable", func(b []byte, o ...Option) (*Reader, error) { return NewReaderWithOptions(bytes.NewReader(b), o...) }},
	{"at", func(b []byte, o ...Option) (*Reader, error) {
		return NewReaderAt(bytes.NewReader(b), int64(len(b)), o...)
	}},
}

var rawPaths = []decodePath{
	{"stream", func(b []byte, o ...Option) (*Reader, error) {
		return NewRawReader(readerOnly{bytes.NewReader(b)}, o...)
	}},
	{"seekable", func(b []byte, o ...Option) (*Reader, error) { return NewRawReader(bytes.NewReader(b), o...) }},
	{"at", func(b []byte, o ...Option) (*Reader, error) {
		return NewRawReaderAt(bytes.NewReader(b), int64(len(b)), o...)
	}},
}

// decodeConfigs are the decoder settings eachDecode runs: serial, parallel
// with the default chunk size, and parallel with the smallest chunks so even
// short inputs span several speculative chunks.
var decodeConfigs = []struct {
	name string
	opts []Option
}{
	{"w1", []Option{WithWorkers(1)}},
	{"w4", []Option{WithWorkers(4)}},
	{"w8c32k", []Option{WithWorkers(8), WithChunkSize(32 << 10)}},
}

// eachDecode decodes comp through every path, decoder config and (for valid
// input) both loop variants, handing f the output and the first error from
// either opening or reading.
func eachDecode(t *testing.T, paths []decodePath, comp []byte, valid bool, f func(name string, z *Reader, got []byte, err error)) {
	t.Helper()
	for _, p := range paths {
		for _, cfg := range decodeConfigs {
			for _, unchecked := range []bool{false, true} {
				if unchecked && !valid {
					continue // WithUnsafeDecode is for trusted input only
				}
				name := fmt.Sprintf("%s/%s/unchecked=%v", p.name, cfg.name, unchecked)
				z, err := p.open(comp, append(cfg.opts, WithUnsafeDecode(unchecked))...)
				var got []byte
				if err == nil {
					got, err = io.ReadAll(z)
				}
				f(name, z, got, err)
				if z != nil {
					z.Close()
				}
			}
		}
	}
}

// TestStdlibFlateStreams runs compress/flate's TestStreams vectors: hand-made
// streams with degenerate, empty, incomplete and oversubscribed trees.
func TestStdlibFlateStreams(t *testing.T) {
	for _, tc := range stdlibTable(t, "flate/flate_test.go", "testCases") {
		desc, want := tc["desc"].(string), tc["want"].(string)
		comp, err := hex.DecodeString(tc["stream"].(string))
		if err != nil {
			t.Fatal(err)
		}
		eachDecode(t, rawPaths, comp, want != "fail", func(name string, _ *Reader, got []byte, err error) {
			switch {
			case want == "fail" && err == nil:
				t.Errorf("%s %s: got nil error, want failure", desc, name)
			case want != "fail" && err != nil:
				t.Errorf("%s %s: %v", desc, name, err)
			case want != "fail" && hex.EncodeToString(got) != want:
				t.Errorf("%s %s: got %x want %s", desc, name, got, want)
			}
		})
	}
}

// TestStdlibFlateTruncated runs compress/flate's truncation vectors: every
// prefix must fail with io.ErrUnexpectedEOF, and what was emitted before the
// failure must be a prefix of the full output.
func TestStdlibFlateTruncated(t *testing.T) {
	vectors := map[string]string{}
	for _, v := range stdlibTable(t, "flate/inflate_test.go", "vectors") {
		vectors[v["input"].(string)] = v["output"].(string)
	}
	// TestTruncatedStreams: all proper prefixes of one stored+empty stream.
	const data = "\x00\f\x00\xf3\xffhello, world\x01\x00\x00\xff\xff"
	for i := range len(data) - 1 {
		vectors[data[:i]] = ""
	}
	for in, out := range vectors {
		eachDecode(t, rawPaths, []byte(in), false, func(name string, _ *Reader, got []byte, err error) {
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("%q %s: err = %v, want io.ErrUnexpectedEOF", in, name, err)
			}
			if out != "" && !strings.HasPrefix(out, string(got)) {
				t.Errorf("%q %s: emitted %q, not a prefix of %q", in, name, got, out)
			}
		})
	}
}

// TestStdlibNlitOutOfRange: a dynamic header with HLIT=288 must be rejected.
func TestStdlibNlitOutOfRange(t *testing.T) {
	stdlibFile(t, "flate/reader_test.go")
	comp := []byte("\xfc\xfe\x36\xe7\x5e\x1c\xef\xb3\x55\x58\x77\xb6\x56\xb5\x43\xf4" +
		"\x6f\xf2\xd2\xe6\x3d\x99\xa0\x85\x8c\x48\xeb\xf8\xda\x83\x04\x2a" +
		"\x75\xc4\xf8\x0f\x12\x11\xb9\xb4\x4b\x09\xa0\xbe\x8b\x91\x4c")
	eachDecode(t, rawPaths, comp, false, func(name string, _ *Reader, _ []byte, err error) {
		if err == nil {
			t.Errorf("%s: got nil error", name)
		}
	})
}

// TestStdlibGunzip runs compress/gzip's TestDecompressor vectors: header
// fields, empty members, concatenation, bad checksums and lengths, and
// trailing garbage.
func TestStdlibGunzip(t *testing.T) {
	for _, tc := range stdlibTable(t, "gzip/gunzip_test.go", "gunzipTests") {
		desc, raw := tc["desc"].(string), tc["raw"].(string)
		comp := tc["gzip"].([]byte)
		wantErr, _ := tc["err"].(error)
		eachDecode(t, gzipPaths, comp, wantErr == nil, func(name string, z *Reader, got []byte, err error) {
			if !errors.Is(err, wantErr) && (wantErr != nil || err != nil) {
				t.Errorf("%s %s: err = %v, want %v", desc, name, err, wantErr)
			}
			if z != nil && z.Name != tc["name"].(string) {
				t.Errorf("%s %s: Name = %q, want %q", desc, name, z.Name, tc["name"])
			}
			if wantErr == nil && string(got) != raw {
				t.Errorf("%s %s: got %q want %q", desc, name, got, raw)
			}
		})
	}
}

// TestStdlibGzipTruncated runs compress/gzip's TestTruncatedStreams: every
// non-empty proper prefix fails with io.ErrUnexpectedEOF.
func TestStdlibGzipTruncated(t *testing.T) {
	for _, tc := range stdlibTable(t, "gzip/gunzip_test.go", "cases") {
		data := tc["data"].([]byte)
		for i := 1; i < len(data); i++ {
			eachDecode(t, gzipPaths, data[:i], false, func(name string, _ *Reader, _ []byte, err error) {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Errorf("%s[:%d] %s: err = %v, want io.ErrUnexpectedEOF", tc["name"], i, name, err)
				}
			})
		}
	}
}

// TestStdlibIssue6550: a corrupt file that once made the stdlib hang.
func TestStdlibIssue6550(t *testing.T) {
	enc, err := os.ReadFile(stdlibFile(t, "gzip/testdata/issue6550.gz.base64"))
	if err != nil {
		t.Fatal(err)
	}
	comp, err := base64.StdEncoding.DecodeString(string(enc))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		eachDecode(t, gzipPaths, comp, false, func(name string, _ *Reader, _ []byte, err error) {
			if err == nil {
				t.Errorf("%s: decode succeeded", name)
			}
		})
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("decode hung")
	}
}

// TestStdlibNilStream: an empty input is zero members, reported as io.EOF.
func TestStdlibNilStream(t *testing.T) {
	for _, p := range gzipPaths {
		if _, err := p.open(nil); err != io.EOF {
			t.Errorf("%s: err = %v, want io.EOF", p.name, err)
		}
	}
}

// TestStdlibCVE202230631: millions of empty members must not exhaust the
// stack.
func TestStdlibCVE202230631(t *testing.T) {
	empty := []byte{0x1f, 0x8b, 0x08, 0x00, 0xa7, 0x8f, 0x43, 0x62, 0x00,
		0x03, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
	n := 4_000_000
	if testing.Short() {
		n = 100_000
	}
	comp := bytes.Repeat(empty, n)
	for _, p := range gzipPaths {
		z, err := p.open(comp, WithWorkers(4))
		if err != nil {
			t.Fatalf("%s: %v", p.name, err)
		}
		if k, err := z.Read(make([]byte, 10)); k != 0 || err != io.EOF {
			t.Errorf("%s: Read = %d, %v; want 0, io.EOF", p.name, k, err)
		}
		z.Close()
	}
}

// TestStdlibCorpus decodes the stdlib's compression corpus at every stdlib
// level, plus the Huffman-only block goldens of compress/flate.
func TestStdlibCorpus(t *testing.T) {
	base := filepath.Dir(stdlibFile(t, "testdata"))
	var files []string
	for _, g := range []string{"testdata/*.txt", "flate/testdata/huffman-*.in"} {
		m, err := filepath.Glob(filepath.Join(base, g))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, m...)
	}
	if len(files) == 0 {
		t.Skip("no stdlib corpus")
	}
	for _, path := range files {
		in, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, level := range []int{flate.HuffmanOnly, flate.NoCompression, flate.BestSpeed, 2, 3, 4, 5, flate.DefaultCompression, 7, 8, flate.BestCompression} {
			var buf bytes.Buffer
			w, _ := flate.NewWriter(&buf, level)
			w.Write(in)
			w.Close()
			eachDecode(t, rawPaths, buf.Bytes(), true, func(name string, _ *Reader, got []byte, err error) {
				if err != nil || !bytes.Equal(got, in) {
					t.Errorf("%s level %d %s: err %v, got %d bytes want %d", filepath.Base(path), level, name, err, len(got), len(in))
				}
			})
		}
		// The golden is one non-final Huffman-only block; close the stream
		// with an empty final fixed block. Its padding decodes as a stored
		// header only when it holds 3+ bits, so stdlib decides validity.
		golden, err := os.ReadFile(strings.TrimSuffix(path, ".in") + ".golden")
		if err != nil {
			continue
		}
		comp := append(append([]byte(nil), golden...), 0x03, 0x00)
		want, werr := io.ReadAll(flate.NewReader(bytes.NewReader(comp)))
		eachDecode(t, rawPaths, comp, werr == nil, func(name string, _ *Reader, got []byte, err error) {
			if (err == nil) != (werr == nil) || (err == nil && !bytes.Equal(got, want)) {
				t.Errorf("%s golden %s: err %v (stdlib %v), got %d bytes (stdlib %d)", filepath.Base(path), name, err, werr, len(got), len(want))
			}
		})
	}
}
