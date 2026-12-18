package gzip

import (
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"slices"
)

// Block is one DEFLATE block as it is in the stream: with its plain text,
// enough to write it back bit for bit (see EmitBlock).
type Block struct {
	Final    bool
	Type     uint8 // 0 stored, 1 fixed, 2 dynamic
	StartBit int64 // absolute bit offset of the block's first header bit
	EndBit   int64 // bit after its last: after end-of-block, or a stored block's data

	// Header is the header's bits as written, LSB-first, starting with
	// BFINAL and BTYPE; HeaderBits counts them. For a dynamic block it holds
	// HLIT, HDIST, HCLEN, the code-length code lengths and the run-length
	// coded code lengths, with whichever of codes 16, 17 and 18 the encoder
	// chose. Bits past HeaderBits in the last byte are zero.
	Header     []byte
	HeaderBits int

	// Stored blocks: the padding bits up to the byte boundary (not
	// necessarily zero) and their count, and LEN. NLEN is ^LEN.
	Pad, PadBits uint8
	Len          uint16

	// Huffman blocks: the tokens in order, end-of-block last.
	Tokens []Token
}

// Token is a literal, a match (length 3-258, distance 1-32768) or
// end-of-block.
type Token uint32

const (
	tokLong258  = 1 << 30
	tokLenShift = 16

	// EndOfBlock is the end-of-block token.
	EndOfBlock Token = 1 << 31
)

// LiteralToken returns the token for literal c.
func LiteralToken(c byte) Token { return Token(c) }

// MatchToken returns the token for a match of length 3-258 at distance
// 1-32768. Length 258 is written as code 285.
func MatchToken(length, dist int) Token {
	return Token(length<<tokLenShift | dist)
}

// Long258Token returns a match of length 258 written as code 284 with
// extra bits 31, which some encoders emit instead of code 285.
func Long258Token(dist int) Token { return MatchToken(258, dist) | tokLong258 }

// IsLiteral reports whether t is a literal.
func (t Token) IsLiteral() bool { return t>>tokLenShift == 0 }

// Literal returns a literal token's byte.
func (t Token) Literal() byte { return byte(t) }

// IsMatch reports whether t is a match.
func (t Token) IsMatch() bool { return t>>tokLenShift&0x1ff != 0 }

// Match returns a match token's length and distance.
func (t Token) Match() (length, dist int) {
	return int(t >> tokLenShift & 0x1ff), int(t & 0xffff)
}

// EOB reports whether t is end-of-block.
func (t Token) EOB() bool { return t == EndOfBlock }

// Long258 reports whether t is a length-258 match written as code 284 with
// extra bits 31.
func (t Token) Long258() bool { return t&tokLong258 != 0 }

func (t Token) String() string {
	switch {
	case t.EOB():
		return "EOB"
	case t.IsMatch():
		l, d := t.Match()
		if t.Long258() {
			return fmt.Sprintf("match(%d,%d,284+31)", l, d)
		}
		return fmt.Sprintf("match(%d,%d)", l, d)
	}
	return fmt.Sprintf("lit(%q)", t.Literal())
}

// parseKeep bounds how much plain text ParseBlocks holds before it slides
// the window down; one block's plain text is always held whole.
const parseKeep = 4 << 20

// ParseBlocks parses the raw DEFLATE stream in r (size bytes) from startBit,
// a block boundary, given the plain text before it: at least the last 32
// KiB of it, or all of it near the stream's start. A match reaching back
// past window is an error.
//
// It calls fn with each block and that block's plain text, both valid only
// during the call, until the final block, an error, or fn returning one.
// end is the bit after the last block parsed. After the final block,
// trailing holds the bits up to the next byte boundary, LSB-first, and
// trailingBits their count.
func ParseBlocks(r io.ReaderAt, size, startBit int64, window []byte,
	fn func(b *Block, plain []byte) error) (end int64, trailing, trailingBits uint8, err error) {
	if startBit < 0 || startBit >= size*8 {
		return startBit, 0, 0, io.ErrUnexpectedEOF
	}
	p := blockParser{r: r, br: newBitReader(r, size, startBit)}
	p.f.br = p.br
	if err := p.br.init(startBit); err != nil {
		return startBit, 0, 0, err
	}
	window = window[len(window)-min(len(window), maxMatchOffset):]
	p.hist = make([]byte, len(window), len(window)+parseKeep)
	copy(p.hist, window)
	end = startBit
	for {
		b, err := p.next()
		if err != nil {
			return end, 0, 0, err
		}
		end = b.EndBit
		if err := fn(b, p.hist[p.blockStart:]); err != nil {
			return end, 0, 0, err
		}
		if b.Final {
			n := uint(-end & 7)
			v, err := p.br.readBits(n)
			return end, uint8(v), uint8(n), err
		}
		if len(p.hist) > parseKeep {
			p.hist = p.hist[:copy(p.hist, p.hist[len(p.hist)-maxMatchOffset:])]
		}
	}
}

type blockParser struct {
	r          io.ReaderAt
	br         *bitReader
	f          inflater // for readHuffman and its tables only
	b          Block
	hist       []byte
	blockStart int
	scratch    []byte
}

func (p *blockParser) corrupt() error { return flate.CorruptInputError(p.br.nextSrc) }

func (p *blockParser) next() (*Block, error) {
	br, b := p.br, &p.b
	*b = Block{Header: b.Header[:0], Tokens: b.Tokens[:0], StartBit: br.bitPos}
	p.blockStart = len(p.hist)
	h, err := br.readBits(3)
	if err != nil {
		return nil, err
	}
	b.Final, b.Type = h&1 == 1, uint8(h>>1)
	b.Header, b.HeaderBits = append(b.Header, byte(h)), 3
	switch b.Type {
	case 0:
		err = p.stored()
	case 1:
		err = p.huffman(&fixedHuffmanDecoder, &fixedDistDecoder)
	case 2:
		if err = p.f.readHuffman(); err != nil {
			return nil, err
		}
		if err = p.header(br.bitPos); err != nil {
			return nil, err
		}
		err = p.huffman(&p.f.h1, &p.f.h2)
	default:
		err = p.corrupt()
	}
	if err != nil {
		return nil, err
	}
	b.EndBit = br.bitPos
	return b, nil
}

// header copies the dynamic header's bits, from the block's start to end,
// out of the source.
func (p *blockParser) header(end int64) error {
	b := &p.b
	start := b.StartBit
	n := int(end - start)
	first, last := start>>3, (end+7)>>3
	p.scratch = slices.Grow(p.scratch[:0], int(last-first)+1)[:last-first+1]
	p.scratch[last-first] = 0 // read by the shift past the last source byte
	src := p.scratch[:last-first]
	if k, err := p.r.ReadAt(src, first); k < len(src) {
		if err == nil || err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return err
	}
	s := uint(start & 7)
	hdr := b.Header[:0]
	for i := 0; i < (n+7)/8; i++ {
		hdr = append(hdr, src[i]>>s|p.scratch[i+1]<<(8-s))
	}
	if r := n & 7; r != 0 {
		hdr[len(hdr)-1] &= 1<<r - 1
	}
	b.Header, b.HeaderBits = hdr, n
	return nil
}

func (p *blockParser) stored() error {
	br, b := p.br, &p.b
	b.PadBits = uint8(-br.bitPos & 7)
	pad, err := br.readBits(uint(b.PadBits))
	if err != nil {
		return err
	}
	b.Pad = uint8(pad)
	ln, err := br.readBits(16)
	if err != nil {
		return err
	}
	nln, err := br.readBits(16)
	if err != nil {
		return err
	}
	if uint16(nln) != ^uint16(ln) {
		return p.corrupt()
	}
	b.Len = uint16(ln)
	n := len(p.hist)
	p.hist = append(p.hist, make([]byte, ln)...)
	return br.readBytes(p.hist[n:])
}

// huffman decodes a Huffman block's tokens and plain text with the
// inflater's tables (values, not symbols: see symValue).
func (p *blockParser) huffman(hl, hd *huffmanDecoder) error {
	br := p.br
	hist, toks := p.hist, p.b.Tokens
	defer func() { p.hist, p.b.Tokens = hist, toks }()
	for {
		v, err := br.huffSym(hl)
		if err != nil {
			return err
		}
		if v < 256 {
			hist = append(hist, byte(v))
			toks = append(toks, Token(v))
			continue
		}
		if v == 256 {
			toks = append(toks, EndOfBlock)
			return nil
		}
		if v < lenFlag {
			return p.corrupt()
		}
		nx := uint(v>>9) & 7
		extra, err := br.readBits(nx)
		if err != nil {
			return err
		}
		length := v&511 + int(extra)
		dv, err := br.huffSym(hd)
		if err != nil {
			return err
		}
		if dv&0x7fff == 0 {
			return p.corrupt()
		}
		if extra, err = br.readBits(uint(dv >> 15)); err != nil {
			return err
		}
		dist := dv&0x7fff + int(extra)
		if dist > len(hist) {
			return p.corrupt()
		}
		t := MatchToken(length, dist)
		if length == 258 && nx == 5 {
			t |= tokLong258
		}
		toks = append(toks, t)
		src := len(hist) - dist
		if dist >= length {
			hist = append(hist, hist[src:src+length]...)
			continue
		}
		for i := range length {
			hist = append(hist, hist[src+i])
		}
	}
}

// BitWriter appends bits LSB-first, DEFLATE's order, to a byte slice.
type BitWriter struct {
	out []byte
	acc uint64
	n   uint
}

// NewBitWriter returns a writer appending to dst whose first byte starts
// with the low leadBits (0-7) bits of lead: a chunk that starts mid-byte
// passes its start bit's offset in the byte, with lead zero to OR the
// joining bytes later, or with the previous chunk's bits.
func NewBitWriter(dst []byte, lead uint8, leadBits uint) *BitWriter {
	return &BitWriter{out: dst, acc: uint64(lead) & (1<<leadBits - 1), n: leadBits & 7}
}

// WriteBits writes the low n bits of v; n is at most 56.
func (w *BitWriter) WriteBits(v uint64, n uint) {
	w.acc |= (v & (1<<n - 1)) << w.n
	w.n += n
	// One store of all eight bytes, then keep the whole ones: n < 64.
	k := w.n >> 3
	l := len(w.out)
	w.out = binary.LittleEndian.AppendUint64(w.out, w.acc)[:l+int(k)]
	w.acc >>= k * 8
	w.n &= 7
}

// Bytes returns the bytes written, the last one zero-padded if partial.
// It is valid until the next write.
func (w *BitWriter) Bytes() []byte {
	if w.n == 0 {
		return w.out
	}
	return append(w.out, byte(w.acc))[:len(w.out)+1]
}

// Pending returns the bits of a partial last byte and their count.
func (w *BitWriter) Pending() (v uint8, n uint) { return uint8(w.acc), w.n }

var errEmit = errors.New("gzip: block not encodable")

// EmitBlock writes b as ParseBlocks gave it: the header's bits, then the
// tokens with the Huffman codes the header's code lengths define (or the
// fixed codes), or a stored block's padding, LEN, NLEN and plain. Writing a
// parse's blocks, then its trailing bits, from a writer started at the
// first block's bit offset in its byte, reproduces the stream exactly.
func EmitBlock(w *BitWriter, b *Block, plain []byte) error {
	if b.HeaderBits < 3 || len(b.Header)*8 < b.HeaderBits {
		return errEmit
	}
	for i := 0; i < b.HeaderBits/8; i++ {
		w.WriteBits(uint64(b.Header[i]), 8)
	}
	if r := uint(b.HeaderBits & 7); r != 0 {
		w.WriteBits(uint64(b.Header[b.HeaderBits/8]), r)
	}
	switch b.Header[0] >> 1 & 3 {
	case 0:
		if b.PadBits != uint8(-w.n&7) || len(plain) != int(b.Len) {
			return errEmit
		}
		w.WriteBits(uint64(b.Pad), uint(b.PadBits))
		w.WriteBits(uint64(b.Len)|uint64(^b.Len)<<16, 32)
		w.out = append(w.out, plain...)
		return nil
	case 1:
		return emitTokens(w, b.Tokens, &fixedCodes)
	case 2:
		var c codes
		if !c.fromHeader(b.Header, b.HeaderBits) {
			return errEmit
		}
		return emitTokens(w, b.Tokens, &c)
	}
	return errEmit
}

// codes holds each symbol's code, bit-reversed for LSB-first writing, with
// its length in the low 4 bits.
type codes struct {
	lit  [maxNumLit + 2]uint32
	dist [32]uint32
}

var fixedCodes codes

func init() {
	var l [288]int
	for i := range l {
		switch {
		case i < 144:
			l[i] = 8
		case i < 256:
			l[i] = 9
		case i < 280:
			l[i] = 7
		default:
			l[i] = 8
		}
	}
	canonicalCodes(fixedCodes.lit[:], l[:])
	for i := range 32 {
		l[i] = 5
	}
	canonicalCodes(fixedCodes.dist[:], l[:32])
}

// canonicalCodes assigns RFC 1951 canonical codes to lengths. It reports
// false for an over-subscribed code.
func canonicalCodes(dst []uint32, lengths []int) bool {
	var count, next [maxCodeLen]int
	for _, n := range lengths {
		count[n]++
	}
	count[0] = 0
	code, left := 0, 1
	for n := 1; n < maxCodeLen; n++ {
		left = left<<1 - count[n]
		if left < 0 {
			return false
		}
		code = (code + count[n-1]) << 1
		next[n] = code
	}
	for i, n := range lengths {
		if n == 0 {
			dst[i] = 0
			continue
		}
		dst[i] = uint32(bits.Reverse16(uint16(next[n])))>>(16-n)<<4 | uint32(n)
		next[n]++
	}
	return true
}

// fromHeader decodes a dynamic header's code lengths and assigns codes.
func (c *codes) fromHeader(hdr []byte, nbits int) bool {
	pos := 3
	get := func(n int) (int, bool) {
		if pos+n > nbits {
			return 0, false
		}
		v := 0
		for i := range n {
			v |= int(hdr[(pos+i)>>3]>>((pos+i)&7)&1) << i
		}
		pos += n
		return v, true
	}
	hl, ok1 := get(5)
	hd, ok2 := get(5)
	hc, ok3 := get(4)
	nlit, ndist, nclen := hl+257, hd+1, hc+4
	if !ok1 || !ok2 || !ok3 || nlit > maxNumLit || ndist > maxNumDist {
		return false
	}
	var clLens [numCodes]int
	for i := range nclen {
		v, ok := get(3)
		if !ok {
			return false
		}
		clLens[codeOrder[i]] = v
	}
	var clCodes [numCodes]uint32
	if !canonicalCodes(clCodes[:], clLens[:]) {
		return false
	}
	var lens [maxNumLit + maxNumDist]int
	for i := 0; i < nlit+ndist; {
		sym := -1
		code := 0
		for n := 1; n <= 7 && sym < 0; n++ {
			bit, ok := get(1)
			if !ok {
				return false
			}
			code |= bit << (n - 1)
			for s, cc := range clCodes {
				if cc != 0 && int(cc&15) == n && int(cc>>4) == code {
					sym = s
					break
				}
			}
		}
		rep, val := 1, sym
		switch sym {
		case -1:
			return false
		case 16:
			if i == 0 {
				return false
			}
			v, ok := get(2)
			rep, val = 3+v, lens[i-1]
			if !ok {
				return false
			}
		case 17:
			v, ok := get(3)
			rep, val = 3+v, 0
			if !ok {
				return false
			}
		case 18:
			v, ok := get(7)
			rep, val = 11+v, 0
			if !ok {
				return false
			}
		}
		if i+rep > nlit+ndist {
			return false
		}
		for range rep {
			lens[i] = val
			i++
		}
	}
	if pos != nbits {
		return false
	}
	clear(c.lit[:])
	clear(c.dist[:])
	return canonicalCodes(c.lit[:nlit], lens[:nlit]) && canonicalCodes(c.dist[:ndist], lens[nlit:nlit+ndist])
}

func emitTokens(w *BitWriter, toks []Token, c *codes) error {
	for i, t := range toks {
		switch {
		case t.IsLiteral():
			e := c.lit[t.Literal()]
			if e == 0 {
				return errEmit
			}
			w.WriteBits(uint64(e>>4), uint(e&15))
		case t.EOB():
			e := c.lit[256]
			if e == 0 || i != len(toks)-1 {
				return errEmit
			}
			w.WriteBits(uint64(e>>4), uint(e&15))
			return nil
		default:
			length, dist := t.Match()
			if length < 3 || length > 258 || dist < 1 || dist > maxMatchOffset ||
				t&^(tokLong258|0x1ffffff) != 0 || t.Long258() && length != 258 {
				return errEmit
			}
			ls, lx, lb := lengthSym(length, t.Long258())
			ds, dx, db := distSym(dist)
			le, de := c.lit[257+ls], c.dist[ds]
			if le == 0 || de == 0 {
				return errEmit
			}
			v := uint64(le >> 4)
			n := uint(le & 15)
			v |= uint64(length-lb) << n
			n += lx
			v |= uint64(de>>4) << n
			n += uint(de & 15)
			v |= uint64(dist-db) << n
			w.WriteBits(v, n+dx)
		}
	}
	return errEmit // no end-of-block
}

// lengthSym returns the length code index (symbol-257), its extra bit count
// and base for a match length.
func lengthSym(length int, long258 bool) (sym int, extra uint, base int) {
	if length == 258 && !long258 {
		return 28, 0, 258
	}
	x := length - 3
	if x < 8 {
		sym = x
	} else {
		l := bits.Len(uint(x)) - 1
		sym = 4*(l-1) + x>>(l-2)&3
	}
	return sym, uint(lengthExtra[sym]), int(lengthBase[sym])
}

// distSym returns the distance code, its extra bit count and base.
func distSym(dist int) (sym int, extra uint, base int) {
	x := dist - 1
	if x < 4 {
		sym = x
	} else {
		l := bits.Len(uint(x)) - 1
		sym = 2*l + x>>(l-1)&1
	}
	if sym >= 4 {
		extra = uint(sym/2 - 1)
	}
	return sym, extra, int(distBase[sym])
}
