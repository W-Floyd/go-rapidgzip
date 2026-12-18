package gzip

import (
	"bytes"
	"compress/flate"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

type parsedBlock struct {
	Block
	plain []byte
}

type parseResult struct {
	blocks        []parsedBlock
	plain         []byte
	end           int64
	trailing, tbn uint8
}

// parseRoundTrip parses comp from startBit and emits every block back,
// requiring the emitted bits to match the source exactly, block by block.
func parseRoundTrip(t testing.TB, comp []byte, startBit int64, window []byte) (parseResult, error) {
	t.Helper()
	w := NewBitWriter(nil, comp[startBit>>3], uint(startBit&7))
	base := startBit &^ 7
	var res parseResult
	end, tr, tbn, err := ParseBlocks(bytes.NewReader(comp), int64(len(comp)), startBit, window, func(b *Block, plain []byte) error {
		if b.StartBit != base+int64(len(w.out))*8+int64(w.n) {
			return fmt.Errorf("block at %d, emitted up to %d", b.StartBit, base+int64(len(w.out))*8+int64(w.n))
		}
		if err := EmitBlock(w, b, plain); err != nil {
			return fmt.Errorf("emit block at %d: %w", b.StartBit, err)
		}
		if got := base + int64(len(w.out))*8 + int64(w.n); got != b.EndBit {
			return fmt.Errorf("block %d-%d emitted to %d", b.StartBit, b.EndBit, got)
		}
		pb := parsedBlock{Block: *b, plain: slices.Clone(plain)}
		pb.Header, pb.Tokens = slices.Clone(b.Header), slices.Clone(b.Tokens)
		res.blocks = append(res.blocks, pb)
		res.plain = append(res.plain, plain...)
		return nil
	})
	res.end, res.trailing, res.tbn = end, tr, tbn
	if err != nil {
		return res, err
	}
	w.WriteBits(uint64(tr), uint(tbn))
	if (end+int64(tbn))&7 != 0 {
		t.Fatalf("end %d + %d trailing bits not byte aligned", end, tbn)
	}
	want := comp[startBit>>3 : (end+int64(tbn))>>3]
	if got := w.Bytes(); !bytes.Equal(got, want) {
		t.Fatalf("emitted %d bytes differ from source %d bytes at %d", len(got), len(want), firstDiff(got, want))
	}
	return res, nil
}

// checkStream round-trips a complete raw stream and checks its plain text,
// returning the byte after the stream.
func checkStream(t *testing.T, name string, comp, want []byte) int64 {
	t.Helper()
	res, err := parseRoundTrip(t, comp, 0, nil)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if !bytes.Equal(res.plain, want) {
		t.Fatalf("%s: plain %d bytes want %d, first diff at %d", name, len(res.plain), len(want), firstDiff(res.plain, want))
	}
	checkLiveBlocks(t, name, comp, res)
	return (res.end + int64(res.tbn)) >> 3
}

// checkLiveBlocks requires WithLiveBlocks to report the blocks ParseBlocks
// gave, with their plain text, whatever the workers and chunk size.
func checkLiveBlocks(t *testing.T, name string, comp []byte, want parseResult) {
	t.Helper()
	for _, c := range []struct{ workers, chunk int }{{1, 0}, {3, 16 << 10}, {8, 64 << 10}} {
		var got []parsedBlock
		z, err := NewRawReaderAt(bytes.NewReader(comp), int64(len(comp)), WithWorkers(c.workers), WithChunkSize(c.chunk),
			WithLiveBlocks(func(b *Block, plain []byte) error {
				pb := parsedBlock{Block: *b, plain: slices.Clone(plain)}
				pb.Header, pb.Tokens = slices.Clone(b.Header), slices.Clone(b.Tokens)
				got = append(got, pb)
				return nil
			}))
		if err != nil {
			t.Fatalf("%s %+v: %v", name, c, err)
		}
		plain, err := io.ReadAll(z)
		z.Close()
		if err != nil {
			t.Fatalf("%s %+v: %v", name, c, err)
		}
		if !bytes.Equal(plain, want.plain) {
			t.Fatalf("%s %+v: plain differs at %d", name, c, firstDiff(plain, want.plain))
		}
		if len(got) != len(want.blocks) {
			t.Fatalf("%s %+v: %d blocks, want %d", name, c, len(got), len(want.blocks))
		}
		for k := range got {
			g, w := got[k], want.blocks[k]
			if len(w.Tokens) == 0 {
				w.Tokens = nil
			}
			if len(g.Tokens) == 0 {
				g.Tokens = nil
			}
			if g.Final != w.Final || g.Type != w.Type || g.StartBit != w.StartBit || g.EndBit != w.EndBit ||
				!bytes.Equal(g.Header, w.Header) || g.HeaderBits != w.HeaderBits || g.Pad != w.Pad || g.PadBits != w.PadBits ||
				g.Len != w.Len || !slices.Equal(g.Tokens, w.Tokens) || !bytes.Equal(g.plain, w.plain) {
				t.Fatalf("%s %+v: block %d at %d differs: %v %v %d-%d %d-%d hdr %d/%d pad %d/%d len %d/%d toks %d/%d plain %d/%d", name, c, k, w.StartBit, g.Final, g.Type, g.StartBit, g.EndBit, w.StartBit, w.EndBit, g.HeaderBits, w.HeaderBits, g.PadBits, w.PadBits, g.Len, w.Len, len(g.Tokens), len(w.Tokens), len(g.plain), len(w.plain))
			}
		}
	}
}

// gzipMembers splits gzip members into their raw deflate streams, using
// ParseBlocks to find where each ends.
func gzipMembers(t *testing.T, gz []byte) (streams [][]byte) {
	t.Helper()
	for len(gz) > 0 {
		if len(gz) < 18 || gz[0] != 0x1f || gz[1] != 0x8b {
			t.Fatalf("not a gzip member")
		}
		flg, p := gz[3], 10
		if flg&flagExtra != 0 {
			p += 2 + int(gz[p]) | int(gz[p+1])<<8
		}
		for _, f := range []byte{flagName, flagComment} {
			if flg&f != 0 {
				p += bytes.IndexByte(gz[p:], 0) + 1
			}
		}
		if flg&flagHdrCrc != 0 {
			p += 2
		}
		gz = gz[p:]
		end, _, tbn, err := ParseBlocks(bytes.NewReader(gz), int64(len(gz)), 0, nil, func(*Block, []byte) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		n := (end + int64(tbn)) >> 3
		streams = append(streams, gz[:n])
		gz = gz[n+8:]
	}
	return streams
}

func flateAt(t testing.TB, in []byte, level int) []byte {
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, level)
	if err != nil {
		t.Fatal(err)
	}
	w.Write(in)
	w.Close()
	return buf.Bytes()
}

var flateLevels = []int{flate.HuffmanOnly, flate.NoCompression, 1, 2, 3, 4, 5, 6, 7, 8, 9}

func TestParseBlocksFlateLevels(t *testing.T) {
	payloads := map[string][]byte{
		"empty":     nil,
		"byte":      {'x'},
		"text":      fixtureChunk("text", 1, 300<<10),
		"realistic": fixtureChunk("realistic", 2, 300<<10),
		"random":    fixtureChunk("random", 3, 200<<10),
		"mixed":     fixtureChunk("mixed", 4, 300<<10),
		"zeros":     make([]byte, 200<<10),
	}
	for name, p := range payloads {
		for _, level := range flateLevels {
			checkStream(t, fmt.Sprintf("%s/%d", name, level), flateAt(t, p, level), p)
		}
	}
}

func TestParseBlocksDifferential(t *testing.T) {
	for _, c := range buildDifferentialCases(t) {
		var plain []byte
		for _, s := range gzipMembers(t, c.comp) {
			res, err := parseRoundTrip(t, s, 0, nil)
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			plain = append(plain, res.plain...)
		}
		if !bytes.Equal(plain, c.want) {
			t.Fatalf("%s: plain differs at %d", c.name, firstDiff(plain, c.want))
		}
	}
}

func TestParseBlocksCrafted(t *testing.T) {
	for name, bs := range craftedCases(t) {
		comp, want := craft(t, bs)
		checkStream(t, name, comp, want)
	}
}

func TestParseBlocksStdlibStreams(t *testing.T) {
	for _, tc := range stdlibTable(t, "flate/flate_test.go", "testCases") {
		desc, want := tc["desc"].(string), tc["want"].(string)
		comp, err := hex.DecodeString(tc["stream"].(string))
		if err != nil {
			t.Fatal(err)
		}
		res, err := parseRoundTrip(t, comp, 0, nil)
		switch {
		case want == "fail" && err == nil:
			t.Errorf("%s: parsed, want failure", desc)
		case want != "fail" && err != nil:
			t.Errorf("%s: %v", desc, err)
		case want != "fail" && hex.EncodeToString(res.plain) != want:
			t.Errorf("%s: got %x want %s", desc, res.plain, want)
		}
	}
}

func TestParseBlocksStdlibCorpus(t *testing.T) {
	base := filepath.Dir(stdlibFile(t, "testdata"))
	files, _ := filepath.Glob(filepath.Join(base, "testdata/*.txt"))
	if len(files) == 0 {
		t.Skip("no stdlib corpus")
	}
	for _, path := range files {
		in, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, level := range flateLevels {
			checkStream(t, fmt.Sprintf("%s/%d", filepath.Base(path), level), flateAt(t, in, level), in)
		}
	}
}

// TestParseBlocksTruncated requires every proper prefix to fail.
func TestParseBlocksTruncated(t *testing.T) {
	p := fixtureChunk("realistic", 5, 20<<10)
	for _, level := range []int{0, 1, 9} {
		comp := flateAt(t, p, level)
		for n := 1; n < len(comp); n++ {
			if _, _, _, err := ParseBlocks(bytes.NewReader(comp[:n]), int64(n), 0, nil, func(*Block, []byte) error { return nil }); err == nil {
				t.Fatalf("level %d: prefix %d of %d parsed", level, n, len(comp))
			}
		}
	}
}

// TestParseBlocksEdgeCases covers bit patterns compress/flate never writes.
func TestParseBlocksEdgeCases(t *testing.T) {
	lc, _ := fixedLengths()
	codes := canonical(lc)
	fixedSym := func(w *bitWriter, s int) { w.code(codes[s], lc[s]) }
	cases := map[string]func(w *bitWriter) []byte{
		"stored-empty-pad": func(w *bitWriter) []byte {
			w.bits(0, 1)
			w.bits(0, 2)
			w.bits(0x15&(1<<((8-w.n)&7)-1), (8-w.n)&7) // nonzero padding
			w.bits(0, 16)
			w.bits(0xffff, 16)
			w.bits(1, 1)
			w.bits(0, 2)
			w.bits(0x1f&(1<<((8-w.n)&7)-1), (8-w.n)&7)
			w.bits(2, 16)
			w.bits(0xfffd, 16)
			w.bits('h', 8)
			w.bits('i', 8)
			return []byte("hi")
		},
		"long258-and-trailing": func(w *bitWriter) []byte {
			w.bits(1, 1)
			w.bits(1, 2)
			fixedSym(w, 'a')
			fixedSym(w, 284)
			w.bits(31, 5)
			w.code(0, 5) // distance 1
			fixedSym(w, 285)
			w.code(0, 5)
			fixedSym(w, 256)
			if w.n > 0 {
				w.bits(0x55&(1<<(8-w.n)-1), 8-w.n) // nonzero trailing bits
			}
			return bytes.Repeat([]byte("a"), 1+258+258)
		},
	}
	for name, build := range cases {
		for off := range uint(8) {
			var w bitWriter
			w.bits(0x6b&(1<<off-1), off)
			want := build(&w)
			w.align()
			res, err := parseRoundTrip(t, w.out, int64(off), nil)
			if err != nil {
				t.Fatalf("%s at bit %d: %v", name, off, err)
			}
			if !bytes.Equal(res.plain, want) {
				t.Fatalf("%s: plain %q", name, res.plain)
			}
			if name == "long258-and-trailing" {
				toks := res.blocks[0].Tokens
				if !toks[1].Long258() || toks[2].Long258() || res.tbn != 0 && res.trailing == 0 {
					t.Fatalf("%s: tokens %v trailing %#x/%d", name, toks, res.trailing, res.tbn)
				}
			}
			if pb := res.blocks[0]; name == "stored-empty-pad" && (pb.PadBits != uint8(5-off)&7 || pb.Pad != 0x15&(1<<pb.PadBits-1) || pb.Len != 0) {
				t.Fatalf("%s at bit %d: block %+v", name, off, pb.Block)
			}
		}
	}
}

// TestParseBlocksBitOffsets starts streams at bit offsets 1-7 of their first
// byte, after unrelated bits.
func TestParseBlocksBitOffsets(t *testing.T) {
	p := fixtureChunk("text", 6, 50<<10)
	// Shifting a stream moves its stored blocks' padding; the edge cases
	// cover stored blocks at every offset.
	for _, level := range []int{1, 6, flate.HuffmanOnly} {
		comp := flateAt(t, p, level)
		for off := uint(1); off < 8; off++ {
			var w bitWriter
			w.bits(0x5a&(1<<off-1), off)
			for _, c := range comp {
				w.bits(uint64(c), 8)
			}
			w.bits(0x3c&(1<<(8-off)-1), 8-off)
			res, err := parseRoundTrip(t, w.out, int64(off), nil)
			if err != nil {
				t.Fatalf("level %d offset %d: %v", level, off, err)
			}
			if !bytes.Equal(res.plain, p) {
				t.Fatalf("level %d offset %d: plain differs", level, off)
			}
		}
	}
}

// TestParseBlocksWindow parses a stream whose matches reach into a preset
// dictionary, and requires a too-short window to fail.
func TestParseBlocksWindow(t *testing.T) {
	all := fixtureChunk("text", 7, 96<<10)
	dict, p := all[:64<<10], all[64<<10:]
	var buf bytes.Buffer
	w, _ := flate.NewWriterDict(&buf, 6, dict)
	w.Write(p)
	w.Close()
	comp := buf.Bytes()
	res, err := parseRoundTrip(t, comp, 0, dict)
	if err != nil || !bytes.Equal(res.plain, p) {
		t.Fatalf("err %v, plain equal %v", err, bytes.Equal(res.plain, p))
	}
	if _, err := parseRoundTrip(t, comp, 0, nil); err == nil {
		t.Fatal("parsed without the window")
	}
}

// TestParseBlocksCheckpoints parses from every boundary WithLiveCheckpoints
// reports, with its window, and requires the blocks of a parse from the start.
func TestParseBlocksCheckpoints(t *testing.T) {
	p := fixtureChunk("realistic", 8, 4<<20)
	for _, level := range []int{1, 6, 9} {
		comp := flateAt(t, p, level)
		full, err := parseRoundTrip(t, comp, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		at := map[int64]int{}
		for i, b := range full.blocks {
			at[b.StartBit] = i
		}
		for _, workers := range []int{1, 0} {
			var cps []Checkpoint
			r, err := NewRawReaderAt(bytes.NewReader(comp), int64(len(comp)), WithWorkers(workers),
				WithLiveCheckpoints(func(c Checkpoint) {
					c.Window = slices.Clone(c.Window)
					cps = append(cps, c)
				}))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(io.Discard, r); err != nil {
				t.Fatal(err)
			}
			r.Close()
			if len(cps) < 2 {
				t.Fatalf("level %d: %d checkpoints", level, len(cps))
			}
			for _, cp := range cps {
				i, ok := at[cp.CompressedBit]
				if !ok {
					t.Fatalf("checkpoint at bit %d is not a block boundary", cp.CompressedBit)
				}
				res, err := parseRoundTrip(t, comp, cp.CompressedBit, cp.Window)
				if err != nil {
					t.Fatalf("level %d from bit %d: %v", level, cp.CompressedBit, err)
				}
				if len(res.blocks) != len(full.blocks)-i {
					t.Fatalf("from bit %d: %d blocks want %d", cp.CompressedBit, len(res.blocks), len(full.blocks)-i)
				}
				for j, b := range res.blocks {
					fb := full.blocks[i+j]
					if b.StartBit != fb.StartBit || b.EndBit != fb.EndBit || !bytes.Equal(b.Header, fb.Header) ||
						!slices.Equal(b.Tokens, fb.Tokens) || !bytes.Equal(b.plain, fb.plain) {
						t.Fatalf("from bit %d: block %d differs", cp.CompressedBit, i+j)
					}
				}
			}
		}
	}
}

// TestParseBlocksTools round-trips the output of external compressors at
// every level, each skipped when not installed.
func TestParseBlocksTools(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	payloads := map[string][]byte{
		"text":      fixtureChunk("text", 11, 1<<20),
		"realistic": fixtureChunk("realistic", 12, 1<<20),
		"random":    fixtureChunk("random", 13, 256<<10),
		"mixed":     fixtureChunk("mixed", 14, 1<<20),
	}
	in := filepath.Join(t.TempDir(), "in")
	type tool struct {
		bin    string
		levels []int
		args   func(l int) []string
		format string // gzip or zlib
	}
	zlibNG := "/opt/homebrew/opt/zlib-ng-compat/lib/libz.dylib"
	tools := map[string]tool{
		"gzip":       {"gzip", seq(1, 9), func(l int) []string { return []string{"-" + strconv.Itoa(l), "-c"} }, "gzip"},
		"pigz":       {"pigz", append(seq(0, 9), 11), func(l int) []string { return []string{"-" + strconv.Itoa(l), "-c"} }, "gzip"},
		"libdeflate": {"libdeflate-gzip", seq(1, 12), func(l int) []string { return []string{"-" + strconv.Itoa(l), "-c"} }, "gzip"},
		"7zip":       {"7zz", []int{1, 3, 5, 7, 9}, func(l int) []string { return []string{"a", "-tgzip", "-mx=" + strconv.Itoa(l), "-si", "-so", "x.gz"} }, "gzip"},
		"zlib":       {"zlib-flate", seq(0, 9), func(l int) []string { return []string{"-compress=" + strconv.Itoa(l)} }, "zlib"},
		"zlib-ng": {"python3", seq(0, 9), func(l int) []string {
			return []string{"-I", "-c", "import ctypes,sys\nz=ctypes.CDLL(sys.argv[1]);d=sys.stdin.buffer.read();n=ctypes.c_ulong(len(d)+len(d)//100+1024);o=ctypes.create_string_buffer(n.value)\nassert z.compress2(o,ctypes.byref(n),d,ctypes.c_ulong(len(d)),int(sys.argv[2]))==0\nsys.stdout.buffer.write(o.raw[:n.value])", zlibNG, strconv.Itoa(l)}
		}, "zlib"},
	}
	for name, tl := range tools {
		t.Run(name, func(t *testing.T) {
			if _, err := exec.LookPath(tl.bin); err != nil {
				t.Skip(tl.bin, " not installed")
			}
			if name == "zlib-ng" {
				if _, err := os.Stat(zlibNG); err != nil {
					t.Skip("zlib-ng not installed")
				}
			}
			for pname, p := range payloads {
				if err := os.WriteFile(in, p, 0o600); err != nil {
					t.Fatal(err)
				}
				for _, l := range tl.levels {
					f, _ := os.Open(in)
					cmd := exec.Command(tl.bin, tl.args(l)...)
					cmd.Stdin = f
					out, err := cmd.Output()
					f.Close()
					if err != nil {
						t.Fatalf("%s -%d: %v", tl.bin, l, err)
					}
					var streams [][]byte
					if tl.format == "zlib" {
						streams = [][]byte{out[2 : len(out)-4]}
					} else {
						streams = gzipMembers(t, out)
					}
					var plain []byte
					for _, s := range streams {
						res, err := parseRoundTrip(t, s, 0, nil)
						if err != nil {
							t.Fatalf("%s/%d: %v", pname, l, err)
						}
						plain = append(plain, res.plain...)
					}
					if !bytes.Equal(plain, p) {
						t.Fatalf("%s/%d: plain differs at %d", pname, l, firstDiff(plain, p))
					}
				}
			}
		})
	}
}

func seq(a, b int) []int {
	var s []int
	for i := a; i <= b; i++ {
		s = append(s, i)
	}
	return s
}

// TestEmitBlockRejects checks EmitBlock refuses blocks it cannot write.
func TestEmitBlockRejects(t *testing.T) {
	fixed := Block{Header: []byte{3}, HeaderBits: 3}
	for name, b := range map[string]Block{
		"no-eob":       {Header: fixed.Header, HeaderBits: 3, Tokens: []Token{LiteralToken('a')}},
		"eob-not-last": {Header: fixed.Header, HeaderBits: 3, Tokens: []Token{EndOfBlock, EndOfBlock}},
		"bad-length":   {Header: fixed.Header, HeaderBits: 3, Tokens: []Token{MatchToken(2, 1), EndOfBlock}},
		"bad-dist":     {Header: fixed.Header, HeaderBits: 3, Tokens: []Token{MatchToken(3, 40000), EndOfBlock}},
		"bad-long258":  {Header: fixed.Header, HeaderBits: 3, Tokens: []Token{MatchToken(257, 1) | tokLong258, EndOfBlock}},
		"type3":        {Header: []byte{7}, HeaderBits: 3},
		"short-header": {Header: []byte{5}, HeaderBits: 3},
	} {
		if err := EmitBlock(NewBitWriter(nil, 0, 0), &b, nil); err == nil {
			t.Errorf("%s: emitted", name)
		}
	}
}

// FuzzParseBlocks requires that ParseBlocks never panics, that whatever it
// parses emits back bit for bit, and that from bit 0 it agrees with
// compress/flate.
func FuzzParseBlocks(f *testing.F) {
	p := fixtureChunk("realistic", 9, 8<<10)
	for _, level := range []int{flate.HuffmanOnly, 0, 1, 6, 9} {
		f.Add(flateAt(f, p[:2<<10], level), uint16(0), uint16(0))
		f.Add(flateAt(f, p, level), uint16(0), uint16(0))
	}
	f.Add([]byte{0x01, 0x00, 0x00, 0xff, 0xff}, uint16(0), uint16(0))
	f.Fuzz(func(t *testing.T, comp []byte, start, win uint16) {
		if len(comp) == 0 {
			return
		}
		startBit := int64(start) % (int64(len(comp)) * 8)
		window := make([]byte, int(win)%(maxMatchOffset+1))
		res, err := parseRoundTrip(t, comp, startBit, window)
		if err != nil || startBit != 0 || len(window) != 0 {
			return
		}
		fr := flate.NewReader(bytes.NewReader(comp))
		want, ferr := io.ReadAll(fr)
		if ferr != nil {
			t.Fatalf("parsed, compress/flate fails: %v", ferr)
		}
		if !bytes.Equal(res.plain, want) {
			t.Fatalf("plain differs from compress/flate at %d", firstDiff(res.plain, want))
		}
	})
}

// randomDynamicHeader writes a dynamic header choosing at random among the
// valid encodings of the code lengths: plain lengths, 16 (also repeating
// zeros, and across the literal/distance boundary), 17 or 18 for any legal
// run, and HLIT, HDIST and HCLEN above the minimum.
func randomDynamicHeader(r *rand.Rand) func(w *bitWriter, litLens, distLens []uint8) {
	return func(w *bitWriter, litLens, distLens []uint8) {
		hlit, hdist := len(litLens), len(distLens)
		for hlit > 257 && litLens[hlit-1] == 0 {
			hlit--
		}
		for hdist > 1 && distLens[hdist-1] == 0 {
			hdist--
		}
		hlit += r.IntN(maxNumLit - hlit + 1)
		hdist += r.IntN(maxNumDist - hdist + 1)
		all := make([]uint8, hlit+hdist)
		copy(all, litLens[:min(hlit, len(litLens))])
		copy(all[hlit:], distLens[:min(hdist, len(distLens))])
		type clSym struct {
			sym   int
			extra uint64
			n     uint
		}
		var syms []clSym
		for i := 0; i < len(all); {
			l, run := all[i], 1
			for i+run < len(all) && all[i+run] == l {
				run++
			}
			var opts []clSym
			opts = append(opts, clSym{int(l), 0, 0})
			if i > 0 && all[i-1] == l && run >= 3 {
				opts = append(opts, clSym{16, uint64(r.IntN(min(run, 6) - 2)), 2})
			}
			if l == 0 && run >= 3 {
				opts = append(opts, clSym{17, uint64(r.IntN(min(run, 10) - 2)), 3})
			}
			if l == 0 && run >= 11 {
				opts = append(opts, clSym{18, uint64(r.IntN(min(run, 138) - 10)), 7})
			}
			s := opts[r.IntN(len(opts))]
			syms = append(syms, s)
			switch s.sym {
			case 16, 17:
				i += 3 + int(s.extra)
			case 18:
				i += 11 + int(s.extra)
			default:
				i++
			}
		}
		freq := make([]int, 19)
		for _, s := range syms {
			freq[s.sym]++
		}
		clLens := huffLengths(freq, 7)
		hclen := 19
		for hclen > 4 && clLens[clOrder[hclen-1]] == 0 {
			hclen--
		}
		hclen += r.IntN(19 - hclen + 1)
		w.bits(uint64(hlit-257), 5)
		w.bits(uint64(hdist-1), 5)
		w.bits(uint64(hclen-4), 4)
		for _, s := range clOrder[:hclen] {
			w.bits(uint64(clLens[s]), 3)
		}
		clCodes := canonical(clLens)
		for _, s := range syms {
			w.code(clCodes[s.sym], clLens[s.sym])
			w.bits(s.extra, s.n)
		}
	}
}

func TestParseBlocksRandomHeaders(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 300 {
		produced := 0
		var bs []block
		for range 1 + r.IntN(3) {
			alpha := 1 + r.IntN(256)
			toks := randomToks(1+r.IntN(400), &produced, func() tok {
				if produced > 0 && r.IntN(3) == 0 {
					return match(3+r.IntN(256), 1+r.IntN(min(produced, maxMatchOffset)))
				}
				return lit(byte(r.IntN(alpha)))
			})
			bs = append(bs, block{kind: 2, toks: toks, header: randomDynamicHeader(r)})
		}
		comp, want := craft(t, bs)
		if ref, err := io.ReadAll(flate.NewReader(bytes.NewReader(comp))); err != nil || !bytes.Equal(ref, want) {
			t.Fatalf("case %d: compress/flate rejects the stream: %v", i, err)
		}
		checkStream(t, fmt.Sprint("case ", i), comp, want)
	}
}
