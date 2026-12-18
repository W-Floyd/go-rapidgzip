package gzip

import (
	"bytes"
	"compress/flate"
	"io"
	"math/rand/v2"
	"sort"
	"testing"
)

// A test-only DEFLATE writer for streams compress/flate never emits: forced
// code lengths (15-bit codes, single-code trees), maximum distances, large
// fixed-Huffman blocks, and dense block transitions.

type bitWriter struct {
	out []byte
	acc uint64
	n   uint
}

func (w *bitWriter) bits(v uint64, n uint) {
	w.acc |= v << w.n
	w.n += n
	for w.n >= 8 {
		w.out = append(w.out, byte(w.acc))
		w.acc >>= 8
		w.n -= 8
	}
}

// code writes a Huffman code, which DEFLATE stores most significant bit first.
func (w *bitWriter) code(c uint32, n uint8) {
	var r uint64
	for i := uint8(0); i < n; i++ {
		r = r<<1 | uint64(c>>i&1)
	}
	w.bits(r, uint(n))
}

func (w *bitWriter) align() {
	if w.n > 0 {
		w.bits(0, 8-w.n)
	}
}

// tok is a literal (length 0) or a match.
type tok struct {
	lit          byte
	length, dist int
}

func lit(b byte) tok             { return tok{lit: b} }
func match(length, dist int) tok { return tok{length: length, dist: dist} }

var (
	craftLenBase  = [...]int{3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258}
	craftLenExtra = [...]uint{0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0}
	craftDistBase = [...]int{1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577}
)

func craftDistExtra(code int) uint {
	if code < 4 {
		return 0
	}
	return uint(code/2 - 1)
}

func lenCode(l int) int {
	if l == 258 {
		return 28
	}
	i := sort.SearchInts(craftLenBase[:], l+1) - 1
	return i
}

func distCode(d int) int { return sort.SearchInts(craftDistBase[:], d+1) - 1 }

// canonical assigns canonical Huffman codes to lengths (RFC 1951 3.2.2).
func canonical(lengths []uint8) []uint32 {
	var count [16]uint32
	for _, l := range lengths {
		count[l]++
	}
	count[0] = 0
	var next [16]uint32
	c := uint32(0)
	for b := 1; b < 16; b++ {
		c = (c + count[b-1]) << 1
		next[b] = c
	}
	codes := make([]uint32, len(lengths))
	for i, l := range lengths {
		if l != 0 {
			codes[i] = next[l]
			next[l]++
		}
	}
	return codes
}

// huffLengths builds code lengths no longer than limit for freq. One used
// symbol gets length 1, an incomplete code DEFLATE allows.
func huffLengths(freq []int, limit uint8) []uint8 {
	f := append([]int(nil), freq...)
	for {
		lengths := make([]uint8, len(f))
		type node struct {
			w    int
			syms []int
		}
		var nodes []node
		for s, w := range f {
			if w > 0 {
				nodes = append(nodes, node{w, []int{s}})
			}
		}
		if len(nodes) == 1 {
			lengths[nodes[0].syms[0]] = 1
			return lengths
		}
		for len(nodes) > 1 {
			sort.SliceStable(nodes, func(i, j int) bool { return nodes[i].w < nodes[j].w })
			a, b := nodes[0], nodes[1]
			for _, s := range a.syms {
				lengths[s]++
			}
			for _, s := range b.syms {
				lengths[s]++
			}
			nodes = append(nodes[2:], node{a.w + b.w, append(append([]int(nil), a.syms...), b.syms...)})
		}
		ok := true
		for _, l := range lengths {
			ok = ok && l <= limit
		}
		if ok {
			return lengths
		}
		for i := range f {
			if f[i] > 0 {
				f[i] = (f[i] + 1) / 2
			}
		}
	}
}

// block is one DEFLATE block. For dynamic blocks nil lengths are derived
// from the tokens; set lengths force a code shape.
type block struct {
	kind     int // 0 stored, 1 fixed, 2 dynamic
	stored   []byte
	toks     []tok
	litLens  []uint8
	distLens []uint8
	header   func(w *bitWriter, litLens, distLens []uint8) // nil: writeDynamicHeader
}

func fixedLengths() (lit, dist []uint8) {
	lit = make([]uint8, 288)
	for i := range lit {
		switch {
		case i < 144:
			lit[i] = 8
		case i < 256:
			lit[i] = 9
		case i < 280:
			lit[i] = 7
		default:
			lit[i] = 8
		}
	}
	dist = make([]uint8, 30)
	for i := range dist {
		dist[i] = 5
	}
	return lit, dist
}

// craft encodes blocks as a raw DEFLATE stream, the last one final, and
// returns it with the bytes it decodes to.
func craft(t testing.TB, blocks []block) (comp, want []byte) {
	t.Helper()
	var w bitWriter
	for bi, b := range blocks {
		final := uint64(0)
		if bi == len(blocks)-1 {
			final = 1
		}
		w.bits(final, 1)
		w.bits(uint64(b.kind), 2)
		if b.kind == 0 {
			w.align()
			n := len(b.stored)
			w.bits(uint64(n), 16)
			w.bits(uint64(^n&0xffff), 16)
			for _, c := range b.stored {
				w.bits(uint64(c), 8)
			}
			want = append(want, b.stored...)
			continue
		}
		litLens, distLens := b.litLens, b.distLens
		if b.kind == 1 {
			litLens, distLens = fixedLengths()
		} else if litLens == nil || distLens == nil {
			lf, df := make([]int, 286), make([]int, 30)
			lf[256] = 1
			for _, tk := range b.toks {
				if tk.length == 0 {
					lf[tk.lit]++
				} else {
					lf[257+lenCode(tk.length)]++
					df[distCode(tk.dist)]++
				}
			}
			if litLens == nil {
				litLens = huffLengths(lf, 15)
			}
			if distLens == nil {
				distLens = []uint8{0}
				if used := huffLengthsOrNil(df); used != nil {
					distLens = used
				}
			}
		}
		if b.kind == 2 {
			if b.header != nil {
				b.header(&w, litLens, distLens)
			} else {
				writeDynamicHeader(&w, litLens, distLens)
			}
		}
		lc, dc := canonical(litLens), canonical(distLens)
		for _, tk := range b.toks {
			if tk.length == 0 {
				if litLens[tk.lit] == 0 {
					t.Fatalf("block %d: literal %d has no code", bi, tk.lit)
				}
				w.code(lc[tk.lit], litLens[tk.lit])
				want = append(want, tk.lit)
				continue
			}
			l, d := lenCode(tk.length), distCode(tk.dist)
			if litLens[257+l] == 0 || d >= len(distLens) || distLens[d] == 0 || tk.dist > len(want) {
				t.Fatalf("block %d: match %d/%d not encodable", bi, tk.length, tk.dist)
			}
			w.code(lc[257+l], litLens[257+l])
			w.bits(uint64(tk.length-craftLenBase[l]), craftLenExtra[l])
			w.code(dc[d], distLens[d])
			w.bits(uint64(tk.dist-craftDistBase[d]), craftDistExtra(d))
			for i := 0; i < tk.length; i++ {
				want = append(want, want[len(want)-tk.dist])
			}
		}
		w.code(lc[256], litLens[256])
	}
	w.align()
	return w.out, want
}

func huffLengthsOrNil(freq []int) []uint8 {
	for _, f := range freq {
		if f > 0 {
			return huffLengths(freq, 15)
		}
	}
	return nil
}

var clOrder = [...]int{16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15}

// writeDynamicHeader writes HLIT/HDIST/HCLEN and the run-length coded code
// lengths, using repeat codes 16, 17 and 18 wherever they apply.
func writeDynamicHeader(w *bitWriter, litLens, distLens []uint8) {
	hlit := len(litLens)
	for hlit > 257 && litLens[hlit-1] == 0 {
		hlit--
	}
	hdist := len(distLens)
	for hdist > 1 && distLens[hdist-1] == 0 {
		hdist--
	}
	all := append(append([]uint8(nil), litLens[:hlit]...), distLens[:hdist]...)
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
		switch {
		case l == 0 && run >= 11:
			run = min(run, 138)
			syms = append(syms, clSym{18, uint64(run - 11), 7})
		case l == 0 && run >= 3:
			syms = append(syms, clSym{17, uint64(run - 3), 3})
		case l != 0 && run >= 4:
			run = min(run-1, 6) + 1
			syms = append(syms, clSym{int(l), 0, 0}, clSym{16, uint64(run - 4), 2})
		default:
			run = 1
			syms = append(syms, clSym{int(l), 0, 0})
		}
		i += run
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

// chainLengths returns a complete code over syms with lengths 1, 2, ...,
// len(syms)-1, len(syms)-1: the deepest codes have len(syms)-1 bits.
func chainLengths(size int, syms []int) []uint8 {
	l := make([]uint8, size)
	for i, s := range syms {
		l[s] = uint8(min(i+1, len(syms)-1))
	}
	return l
}

// randomToks emits n tokens drawn by pick, keeping every match in range of
// what the stream has produced (produced counts bytes before these tokens).
func randomToks(n int, produced *int, pick func() tok) []tok {
	toks := make([]tok, 0, n)
	for len(toks) < n {
		tk := pick()
		if tk.length != 0 && tk.dist > *produced {
			tk = lit('a') // coded in every alphabet these cases use
		}
		toks = append(toks, tk)
		if tk.length == 0 {
			*produced++
		} else {
			*produced += tk.length
		}
	}
	return toks
}

func randomLits(r *rand.Rand, n int, produced *int) []tok {
	return randomToks(n, produced, func() tok { return lit(byte(r.IntN(256))) })
}

func craftedCases(t testing.TB) map[string][]block {
	r := rand.New(rand.NewPCG(1, 2))
	cases := map[string][]block{}

	// Overlapping copies: distances 1-16 straddle the word-copy paths'
	// dist < 8 and dist >= 8 split; lengths span 3-258.
	{
		p := 0
		var bs []block
		for range 8 {
			bs = append(bs, block{kind: 2, toks: randomToks(40_000, &p, func() tok {
				if r.IntN(3) == 0 {
					return lit(byte(r.IntN(256)))
				}
				return match(3+r.IntN(256), 1+r.IntN(16))
			})})
		}
		cases["overlap-short-dist"] = bs
	}

	// Maximum and near-maximum distances, repeatedly wrapping the
	// sequential decoder's history ring.
	{
		p := 0
		bs := []block{{kind: 2, toks: randomLits(r, 40_000, &p)}}
		for range 6 {
			bs = append(bs, block{kind: 2, toks: randomToks(30_000, &p, func() tok {
				switch r.IntN(4) {
				case 0:
					return lit(byte(r.IntN(256)))
				case 1:
					return match(258, 32768)
				case 2:
					return match(3+r.IntN(4), 32768-r.IntN(64))
				}
				return match(3+r.IntN(256), 24577+r.IntN(8192))
			})})
		}
		cases["max-dist"] = bs
	}

	// Every length and distance code at both ends of its extra-bit range,
	// in fixed and dynamic blocks.
	{
		p := 0
		prefix := randomLits(r, 33_000, &p)
		var all []tok
		for code := range 29 {
			for _, l := range []int{craftLenBase[code], craftLenBase[code] + (1 << craftLenExtra[code]) - 1} {
				for dc := range 30 {
					for _, d := range []int{craftDistBase[dc], craftDistBase[dc] + (1 << craftDistExtra(dc)) - 1} {
						all = append(all, match(min(l, 258), d), lit(byte(code^dc)))
					}
				}
			}
		}
		cases["all-codes-fixed"] = []block{{kind: 2, toks: prefix}, {kind: 1, toks: all}}
		cases["all-codes-dynamic"] = []block{{kind: 2, toks: prefix}, {kind: 2, toks: all}}
	}

	// 15-bit codes, past the primary lookup table, for literals in one case
	// and for lengths and distances in the other; uniform symbol choice
	// makes the deep codes as common as the shallow ones.
	for _, deepLits := range []bool{true, false} {
		// 16 symbols, shallowest first: chainLengths gives the last two
		// 15-bit codes.
		litSyms := []int{256, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 257, 260, 265, 270, 284, 285}
		name := "deep-codes-lengths"
		if deepLits {
			litSyms = []int{256, 257, 260, 265, 270, 284, 285, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'y', 'z'}
			name = "deep-codes-literals"
		}
		ll := chainLengths(286, litSyms)
		dl := chainLengths(30, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
		p := 0
		var bs []block
		for range 10 {
			bs = append(bs, block{kind: 2, litLens: ll, distLens: dl, toks: randomToks(30_000, &p, func() tok {
				s := litSyms[1+r.IntN(len(litSyms)-1)]
				if s < 256 {
					return lit(byte(s))
				}
				c := s - 257
				l := craftLenBase[c] + r.IntN(1<<craftLenExtra[c])
				dc := r.IntN(16)
				return match(min(l, 258), craftDistBase[dc]+r.IntN(1<<craftDistExtra(dc)))
			})})
		}
		cases[name] = bs
	}

	// A distance tree with one code (incomplete, allowed): only dist 1,
	// then only the farthest distance code.
	{
		p := 0
		one := make([]uint8, 30)
		one[0] = 1
		far := make([]uint8, 30)
		far[29] = 1
		cases["single-dist-code"] = []block{
			{kind: 2, distLens: one, toks: randomToks(50_000, &p, func() tok {
				if r.IntN(2) == 0 {
					return lit(byte(r.IntN(256)))
				}
				return match(3+r.IntN(256), 1)
			})},
			{kind: 2, distLens: far, toks: randomToks(50_000, &p, func() tok {
				if r.IntN(2) == 0 {
					return lit(byte(r.IntN(256)))
				}
				return match(3+r.IntN(256), 24577+r.IntN(8192))
			})},
		}
	}

	// Literal-only dynamic blocks with an empty distance tree (HDIST=1,
	// length 0), long enough for the multi-literal fast path.
	{
		p := 0
		var bs []block
		for range 4 {
			bs = append(bs, block{kind: 2, toks: randomLits(r, 150_000, &p)})
		}
		cases["no-dist-codes"] = bs
	}

	// One large fixed-Huffman block; compress/flate only emits small ones.
	{
		p := 0
		cases["large-fixed"] = []block{{kind: 1, toks: randomToks(300_000, &p, func() tok {
			if r.IntN(2) == 0 {
				return lit(byte('a' + r.IntN(8)))
			}
			return match(3+r.IntN(256), 1+r.IntN(32768))
		})}}
	}

	// Thousands of tiny blocks of every type, including empty stored and
	// empty Huffman blocks, with matches reaching back across them.
	{
		p := 0
		var bs []block
		for range 6000 {
			n := r.IntN(5)
			switch r.IntN(3) {
			case 0:
				s := make([]byte, n)
				for i := range s {
					s[i] = byte(r.IntN(256))
				}
				p += n
				bs = append(bs, block{kind: 0, stored: s})
			default:
				bs = append(bs, block{kind: 1 + r.IntN(2), toks: randomToks(n, &p, func() tok {
					if r.IntN(2) == 0 {
						return lit(byte(r.IntN(256)))
					}
					return match(3+r.IntN(256), 1+r.IntN(4096))
				})})
			}
		}
		bs = append(bs, block{kind: 0})
		cases["tiny-blocks"] = bs
	}

	// Maximum-size stored blocks, then matches into them across the block
	// boundary, then an empty final stored block.
	{
		s := make([]byte, 65535)
		for i := range s {
			s[i] = byte(r.IntN(256))
		}
		p := 2 * 65535
		cases["stored-max"] = []block{
			{kind: 0, stored: s},
			{kind: 0, stored: s},
			{kind: 2, toks: randomToks(100_000, &p, func() tok {
				return match(3+r.IntN(256), 1+r.IntN(32768))
			})},
			{kind: 0},
		}
	}

	// Full-width header: HLIT=286 and HDIST=30 with every symbol coded
	// (226 8-bit and 60 9-bit literal/length codes; 2 4-bit and 28 5-bit
	// distance codes), run-length coded with repeat code 16.
	{
		ll := make([]uint8, 286)
		for i := range ll {
			ll[i] = 8
			if i >= 226 {
				ll[i] = 9
			}
		}
		dl := make([]uint8, 30)
		for i := range dl {
			dl[i] = 5
		}
		dl[0], dl[1] = 4, 4
		p := 0
		cases["full-header"] = []block{
			{kind: 2, litLens: ll, distLens: dl, toks: randomLits(r, 40_000, &p)},
			{kind: 2, litLens: ll, distLens: dl, toks: randomToks(40_000, &p, func() tok {
				if r.IntN(2) == 0 {
					return lit(byte(r.IntN(256)))
				}
				return match(3+r.IntN(256), 1+r.IntN(32768))
			})},
		}
	}
	return cases
}

// TestCraftedStreams decodes hand-built streams through every entry point
// and config. compress/flate must agree with the writer, which checks the
// stream itself is valid DEFLATE.
func TestCraftedStreams(t *testing.T) {
	for name, bs := range craftedCases(t) {
		t.Run(name, func(t *testing.T) {
			comp, want := craft(t, bs)
			ref, err := io.ReadAll(flate.NewReader(bytes.NewReader(comp)))
			if err != nil || !bytes.Equal(ref, want) {
				t.Fatalf("compress/flate rejects crafted stream: err %v, %d bytes want %d", err, len(ref), len(want))
			}
			eachDecode(t, rawPaths, comp, true, func(path string, _ *Reader, got []byte, err error) {
				if err != nil || !bytes.Equal(got, want) {
					t.Errorf("%s: err %v, got %d bytes want %d (first diff at %d)", path, err, len(got), len(want), firstDiff(got, want))
				}
			})
			gz := wrapGzip(comp, want)
			eachDecode(t, gzipPaths, gz, true, func(path string, _ *Reader, got []byte, err error) {
				if err != nil || !bytes.Equal(got, want) {
					t.Errorf("gzip %s: err %v, got %d bytes want %d (first diff at %d)", path, err, len(got), len(want), firstDiff(got, want))
				}
			})
		})
	}
}

func firstDiff(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

// wrapGzip frames a raw DEFLATE stream as one gzip member.
func wrapGzip(def, plain []byte) []byte {
	out := []byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255}
	out = append(out, def...)
	out = le.AppendUint32(out, crc32Of(plain))
	return le.AppendUint32(out, uint32(len(plain)))
}
