package gzip

// Portions of this file are adapted from the Go standard library's
// compress/flate package (inflate.go, dict_decoder.go):
//
// Copyright 2009 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

import (
	"compress/flate"
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
)

const (
	maxCodeLen        = 16
	maxNumLit         = 286
	maxNumDist        = 30
	numCodes          = 19
	maxMatchOffset    = 1 << 15
	huffmanChunkBits  = 11
	huffmanNumChunks  = 1 << huffmanChunkBits
	huffmanCountMask  = 15
	huffmanValueShift = 4

	// litFlag marks primary-table entries that decode a literal, so the
	// fast loops test for one with a sign check.
	litFlag = 1 << 31

	// Symbol entries keep the code length plus the symbol's extra bits at
	// totalShift, so the fast loops consume both with one shift.
	totalShift = 24
	valueMask  = 1<<(totalShift-huffmanValueShift) - 1
)

var codeOrder = [...]int{16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15}

// huffmanDecoder is a lookup-table based Huffman decoder.
type huffmanDecoder struct {
	min      int
	chunks   [huffmanNumChunks]uint32
	links    [][]uint32
	linkMask uint32
}

func (h *huffmanDecoder) init(lengths []int, kind int) bool {
	h.min = 0
	h.linkMask = 0
	clear(h.chunks[:])
	var count [maxCodeLen]int
	var min, max int
	for _, n := range lengths {
		if n == 0 {
			continue
		}
		if min == 0 || n < min {
			min = n
		}
		if n > max {
			max = n
		}
		count[n]++
	}
	if max == 0 {
		return true
	}
	code := 0
	var nextcode [maxCodeLen]int
	for i := min; i <= max; i++ {
		code <<= 1
		nextcode[i] = code
		code += count[i]
	}
	if code != 1<<uint(max) && (code != 1 || max != 1) {
		return false
	}
	h.min = min
	if max > huffmanChunkBits {
		numLinks := 1 << (uint(max) - huffmanChunkBits)
		h.linkMask = uint32(numLinks - 1)
		link := nextcode[huffmanChunkBits+1] >> 1
		numOuter := huffmanNumChunks - link
		if cap(h.links) < numOuter {
			h.links = make([][]uint32, numOuter)
		} else {
			h.links = h.links[:numOuter]
		}
		for j := uint(link); j < huffmanNumChunks; j++ {
			reverse := int(bits.Reverse16(uint16(j)))
			reverse >>= uint(16 - huffmanChunkBits)
			off := j - uint(link)
			h.chunks[reverse] = uint32(off<<huffmanValueShift | (huffmanChunkBits + 1))
			if cap(h.links[off]) < numLinks {
				h.links[off] = make([]uint32, numLinks)
			} else {
				h.links[off] = h.links[off][:numLinks]
				clear(h.links[off])
			}
		}
	}
	for i, n := range lengths {
		if n == 0 {
			continue
		}
		code := nextcode[n]
		nextcode[n]++
		v := symValue(kind, i)
		chunk := uint32(v<<huffmanValueShift | n | (n+symExtra(kind, v))<<totalShift)
		reverse := int(bits.Reverse16(uint16(code)))
		reverse >>= uint(16 - n)
		if n <= huffmanChunkBits {
			if kind == symLitLen && i < 256 {
				chunk |= litFlag
			}
			for off := reverse; off < len(h.chunks); off += 1 << uint(n) {
				h.chunks[off] = chunk
			}
		} else {
			j := reverse & (huffmanNumChunks - 1)
			value := h.chunks[j] >> huffmanValueShift
			linktab := h.links[value]
			reverse >>= huffmanChunkBits
			for off := reverse; off < len(linktab); off += 1 << uint(n-huffmanChunkBits) {
				linktab[off] = chunk
			}
		}
	}
	return true
}

var fixedHuffmanDecoder, fixedDistDecoder huffmanDecoder

func init() {
	var bits [288]int
	for i := 0; i < 144; i++ {
		bits[i] = 8
	}
	for i := 144; i < 256; i++ {
		bits[i] = 9
	}
	for i := 256; i < 280; i++ {
		bits[i] = 7
	}
	for i := 280; i < 288; i++ {
		bits[i] = 8
	}
	fixedHuffmanDecoder.init(bits[:], symLitLen)
	// Distance codes 30 and 31 complete the 5-bit code; decoding rejects them.
	for i := range 32 {
		bits[i] = 5
	}
	fixedDistDecoder.init(bits[:32], symDist)
}

// Table values by symbol kind. symLitLen keeps literals and end-of-block
// as is and maps length symbols to lenFlag | extra<<9 | base; invalid
// 286/287 map to 257. symDist maps distance symbols to extra<<15 | base;
// invalid 30/31 map to 0. Decoders then need no per-symbol base tables.
const (
	symRaw = iota
	symLitLen
	symDist

	lenFlag = 1 << 15
)

var (
	lengthBase  = [29]uint16{3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258}
	lengthExtra = [29]uint8{0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0}
	distBase    = [30]uint16{1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577}
)

// symExtra is the number of extra bits after a symbol with value v.
func symExtra(kind, v int) int {
	switch {
	case kind == symLitLen && v&lenFlag != 0:
		return v >> 9 & 7
	case kind == symDist:
		return v >> 15
	}
	return 0
}

func symValue(kind, sym int) int {
	switch kind {
	case symLitLen:
		switch {
		case sym <= 256:
			return sym
		case sym < 257+len(lengthBase):
			i := sym - 257
			return lenFlag | int(lengthExtra[i])<<9 | int(lengthBase[i])
		default:
			return 257
		}
	case symDist:
		if sym < len(distBase) {
			extra := 0
			if sym >= 4 {
				extra = sym/2 - 1
			}
			return extra<<15 | int(distBase[sym])
		}
		return 0
	}
	return sym
}

// bitReader reads deflate bit streams from an io.ReaderAt starting at an
// arbitrary absolute bit position. Bit position tracks the next unread bit;
// bits are consumed LSB-first as required by RFC 1951.
type bitReader struct {
	src     io.ReaderAt
	size    int64
	buf     []byte
	bufOff  int64
	bufLen  int
	b       uint64
	nb      uint
	bitPos  int64 // absolute bit position of the low bit in b
	nextSrc int64 // next whole source byte to load into b
}

func newBitReader(src io.ReaderAt, size int64, bitPos int64) *bitReader {
	return &bitReader{src: src, size: size, bitPos: bitPos}
}

func newBitReaderBuf(src io.ReaderAt, size int64, bitPos int64, buf []byte) *bitReader {
	return &bitReader{src: src, size: size, bitPos: bitPos, buf: buf}
}

// viewerAt is a source that lends its own buffered bytes instead of copying
// them into the bitReader's buffer.
type viewerAt interface {
	// viewAt returns up to n bytes at off, valid until the next call.
	viewAt(off int64, n int) ([]byte, error)
}

func (br *bitReader) byteAt(off int64) (byte, error) {
	if off < br.bufOff || off >= br.bufOff+int64(br.bufLen) {
		if off < 0 || (br.size >= 0 && off >= br.size) {
			return 0, io.ErrUnexpectedEOF
		}
		if v, ok := br.src.(viewerAt); ok {
			b, err := v.viewAt(off, 64<<10)
			if len(b) == 0 {
				if err == nil || err == io.EOF {
					err = io.ErrUnexpectedEOF
				}
				return 0, err
			}
			br.buf, br.bufOff, br.bufLen = b, off, len(b)
			return b[0], nil
		}
		// Start small and double: a chunk of a tiny member must not copy
		// 64 KiB it will never decode.
		want := min(max(2*br.bufLen, 4<<10), 64<<10)
		if cap(br.buf) < want {
			br.buf = make([]byte, 64<<10)
		}
		br.buf = br.buf[:want]
		n, err := br.src.ReadAt(br.buf, off)
		if n == 0 {
			if err == io.EOF {
				return 0, io.ErrUnexpectedEOF
			}
			if err != nil {
				return 0, err
			}
			return 0, io.ErrUnexpectedEOF
		}
		br.bufOff = off
		br.bufLen = n
	}
	return br.buf[off-br.bufOff], nil
}

// init positions the reader at absolute bit position p and primes the bit
// accumulator with the bits remaining in the starting byte.
func (br *bitReader) init(p int64) error {
	br.b = 0
	br.nb = 0
	br.bitPos = p
	byteIdx := p >> 3
	shift := uint(p & 7)
	c, err := br.byteAt(byteIdx)
	if err != nil {
		return err
	}
	br.b = uint64(c) >> shift
	br.nb = 8 - shift
	br.nextSrc = byteIdx + 1
	return nil
}

func (br *bitReader) moreBits() error {
	return br.fill()
}

// fill adds source bytes to the bit accumulator. When at least eight buffered
// bytes are available it loads one little-endian word and takes every whole
// byte that fits without overflowing the 64-bit accumulator; otherwise it
// falls back to a single byte from nextByte (which refills the buffer).
func (br *bitReader) fill() error {
	if br.nb < 32 {
		off := br.nextSrc - br.bufOff
		if off >= 0 && off+8 <= int64(br.bufLen) {
			val := binary.LittleEndian.Uint64(br.buf[off:])
			take := (64 - br.nb) >> 3
			if take < 8 {
				val &= 1<<(take*8) - 1
			}
			br.b |= val << br.nb
			br.nb += take * 8
			br.nextSrc += int64(take)
			return nil
		}
	}
	c, err := br.nextByte()
	if err != nil {
		return err
	}
	br.b |= uint64(c) << br.nb
	br.nb += 8
	return nil
}

// nextByte returns the byte at nextSrc and advances it. The common case
// (nextSrc already buffered) is inlined to avoid a call per input byte.
func (br *bitReader) nextByte() (byte, error) {
	off := br.nextSrc - br.bufOff
	if uint64(off) < uint64(br.bufLen) {
		br.nextSrc++
		return br.buf[off], nil
	}
	return br.nextByteSlow()
}

func (br *bitReader) nextByteSlow() (byte, error) {
	c, err := br.byteAt(br.nextSrc)
	if err != nil {
		return 0, err
	}
	br.nextSrc++
	return c, nil
}

// consume drops n bits from the accumulator.
func (br *bitReader) consume(n uint) {
	br.b >>= n
	br.nb -= n
	br.bitPos += int64(n)
}

func (br *bitReader) readBits(n uint) (uint32, error) {
	for br.nb < n {
		if err := br.moreBits(); err != nil {
			return 0, err
		}
	}
	v := br.b & (1<<n - 1)
	br.consume(n)
	return uint32(v), nil
}

// readBytes fills dst with whole bytes from a byte-aligned position: first
// from the accumulator, then straight from the source buffer.
func (br *bitReader) readBytes(dst []byte) error {
	i := 0
	for ; i < len(dst) && br.nb >= 8; i++ {
		dst[i] = byte(br.b)
		br.b >>= 8
		br.nb -= 8
	}
	for i < len(dst) {
		off := br.nextSrc - br.bufOff
		if off < 0 || off >= int64(br.bufLen) {
			if _, err := br.byteAt(br.nextSrc); err != nil {
				br.bitPos += int64(i) * 8
				return err
			}
			continue
		}
		c := copy(dst[i:], br.buf[off:br.bufLen])
		i += c
		br.nextSrc += int64(c)
	}
	br.bitPos += int64(len(dst)) * 8
	return nil
}

// appendBits appends the source's bits from start to end, LSB-first
// from bit 0 of a new byte, zero past end: from the buffer if it holds
// them, else read again.
func (br *bitReader) appendBits(dst []byte, start, end int64) ([]byte, error) {
	first, last := start>>3, (end+7)>>3
	var src []byte
	if first >= br.bufOff && last+1 <= br.bufOff+int64(br.bufLen) {
		src = br.buf[first-br.bufOff : last+1-br.bufOff]
	} else {
		src = make([]byte, last+1-first) // the byte past last, if any, stays zero
		if k, err := br.src.ReadAt(src, first); int64(k) < last-first {
			if err == nil || err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return dst, err
		}
	}
	s, n := uint(start&7), int(end-start)
	for i := 0; i < (n+7)/8; i++ {
		dst = append(dst, src[i]>>s|src[i+1]<<(8-s))
	}
	if r := n & 7; r != 0 {
		dst[len(dst)-1] &= 1<<r - 1
	}
	return dst, nil
}

func (br *bitReader) alignToByte() {
	if r := uint(br.bitPos & 7); r != 0 {
		br.consume(8 - r)
	}
}

func (br *bitReader) huffSym(h *huffmanDecoder) (int, error) {
	for {
		if br.nb < uint(h.min) {
			if err := br.fill(); err != nil {
				return 0, err
			}
			continue
		}
		chunk := h.chunks[br.b&(huffmanNumChunks-1)]
		n := uint(chunk & huffmanCountMask)
		if n > huffmanChunkBits {
			if br.nb <= huffmanChunkBits {
				if err := br.fill(); err != nil {
					return 0, err
				}
				continue
			}
			chunk = h.links[chunk>>huffmanValueShift][(br.b>>huffmanChunkBits)&uint64(h.linkMask)]
			n = uint(chunk & huffmanCountMask)
		}
		if n == 0 {
			return 0, flate.CorruptInputError(br.nextSrc)
		}
		if n <= br.nb {
			br.b >>= n
			br.nb -= n
			br.bitPos += int64(n)
			return int(chunk >> huffmanValueShift & valueMask), nil
		}
		if err := br.fill(); err != nil {
			return 0, err
		}
	}
}

// dictDecoder is the LZ77 circular sliding dictionary. The ring holds twice
// the window, so the up to 7 bytes a word-copied match writes past its end
// land beyond any match distance; 8 bytes of capacity past the ring take
// the overshoot at the ring's end.
type dictDecoder struct {
	hist  []byte
	wrPos int
	rdPos int
	full  bool
}

func (dd *dictDecoder) init(size int, dict []byte) {
	n := 2 * size
	if cap(dd.hist) < n+8 {
		dd.hist = make([]byte, n, n+8)
	}
	dd.hist = dd.hist[:n]
	dd.wrPos, dd.rdPos, dd.full = 0, 0, false
	if len(dict) > len(dd.hist) {
		dict = dict[len(dict)-len(dd.hist):]
	}
	dd.wrPos = copy(dd.hist, dict)
	if dd.wrPos == len(dd.hist) {
		dd.wrPos = 0
		dd.full = true
	}
	dd.rdPos = dd.wrPos
}

func (dd *dictDecoder) histSize() int {
	if dd.full {
		return len(dd.hist)
	}
	return dd.wrPos
}

func (dd *dictDecoder) availWrite() int { return len(dd.hist) - dd.wrPos }

func (dd *dictDecoder) writeByte(c byte) {
	dd.hist[dd.wrPos] = c
	dd.wrPos++
}

func (dd *dictDecoder) writeCopy(dist, length int) int {
	dstBase := dd.wrPos
	dstPos := dstBase
	srcPos := dstPos - dist
	endPos := min(dstPos+length, len(dd.hist))
	if srcPos < 0 {
		srcPos += len(dd.hist)
		dstPos += copy(dd.hist[dstPos:endPos], dd.hist[srcPos:])
		srcPos = 0
	}
	for dstPos < endPos {
		dstPos += copy(dd.hist[dstPos:endPos], dd.hist[srcPos:dstPos])
	}
	dd.wrPos = dstPos
	return dstPos - dstBase
}

func (dd *dictDecoder) tryWriteCopy(dist, length int) int {
	dstPos := dd.wrPos
	endPos := dstPos + length
	if dstPos < dist || endPos > len(dd.hist) {
		return 0
	}
	dstBase := dstPos
	srcPos := dstPos - dist
	for dstPos < endPos {
		dstPos += copy(dd.hist[dstPos:endPos], dd.hist[srcPos:dstPos])
	}
	dd.wrPos = dstPos
	return dstPos - dstBase
}

func (dd *dictDecoder) readFlush() []byte {
	toRead := dd.hist[dd.rdPos:dd.wrPos]
	dd.rdPos = dd.wrPos
	if dd.wrPos == len(dd.hist) {
		dd.wrPos, dd.rdPos = 0, 0
		dd.full = true
	}
	return toRead
}

// window returns the last min(decoded, windowSize) bytes in chronological
// order. It must be called when there is no pending unread output.
func (dd *dictDecoder) window(windowSize int) []byte {
	n := min(dd.histSize(), windowSize)
	if n == 0 {
		return nil
	}
	w := make([]byte, n)
	end := dd.wrPos
	if end == 0 {
		end = len(dd.hist)
	}
	if end >= n {
		copy(w, dd.hist[end-n:end])
		return w
	}
	k := copy(w, dd.hist[len(dd.hist)-(n-end):])
	copy(w[k:], dd.hist[:end])
	return w
}

// inflater decodes raw deflate blocks from a bitReader.
type inflater struct {
	br       *bitReader
	h1, h2   huffmanDecoder
	litBits  [maxNumLit + maxNumDist]int
	codeBits [numCodes]int
	dict     dictDecoder
	final    bool
	sink     func([]byte) error // receives emitted bytes (may be nil)
	emitted  int64              // bytes handed to sink

	// pause, in dictionary mode, makes nextBlock return after a flush that
	// leaves its block unfinished, so each call flushes at most once and the
	// flushed bytes stay valid in the ring until the next call, which resumes.
	pause      bool
	resume     uint8 // resumeNone, resumeHuffman or resumeStored
	top, hd    *huffmanDecoder
	copyDist   int // match a pause left unfinished
	copyLen    int
	storedLeft int

	// unchecked selects the generated fast loops without bounds checks.
	unchecked bool

	// Byte output mode (parallel speculative chunks). When bw != nil the
	// dictionary is bypassed and output is written into bw.out with window
	// references recorded as spans.
	bw *byteWriter

	// rec, in byte output mode, appends every token decoded to toks, for
	// WithLiveBlocks; a run of literals is one tokLitRun, counted in litRun
	// until a match or end-of-block ends it.
	rec    bool
	toks   []Token
	litRun int
}

// tokLitRun marks, in recorded tokens, a run of literals, their count in the
// low bits: the bytes are the output's, and a token per literal would
// cost 4 bytes per byte of literal-heavy text.
const tokLitRun Token = 1 << 29

func (f *inflater) flushLitRun() {
	if f.litRun > 0 {
		f.toks, f.litRun = append(f.toks, tokLitRun|Token(f.litRun)), 0
	}
}

// reset prepares a reused inflater for a new stream read by br. Huffman
// tables and code-length scratch are rebuilt by every block before use, so
// they keep their allocations; the dictionary is the caller's to init.
func (f *inflater) reset(br *bitReader) {
	f.br = br
	f.final, f.emitted = false, 0
	f.sink, f.bw, f.pause, f.unchecked, f.rec, f.litRun = nil, nil, false, false, false, 0
	f.resume, f.top, f.hd = resumeNone, nil, nil
	f.copyDist, f.copyLen, f.storedLeft = 0, 0, 0
}

func newInflater(src io.ReaderAt, size int64, bitPos int64, dict []byte, windowSize int, sink func([]byte) error) (*inflater, error) {
	inf := &inflater{
		br:   newBitReader(src, size, bitPos),
		sink: sink,
	}
	inf.dict.init(windowSize, dict)
	if err := inf.br.init(bitPos); err != nil {
		return nil, err
	}
	return inf, nil
}

func (f *inflater) flush() error {
	buf := f.dict.readFlush()
	if len(buf) == 0 || f.sink == nil {
		return nil
	}
	f.emitted += int64(len(buf))
	return f.sink(buf)
}

const (
	resumeNone uint8 = iota
	resumeHuffman
	resumeStored
)

var errPaused = errors.New("paused")

// flushMid flushes a full ring inside a block. When pausing it returns
// errPaused, which unwinds to nextBlock.
func (f *inflater) flushMid() error {
	if err := f.flush(); err != nil {
		return err
	}
	if f.pause {
		return errPaused
	}
	return nil
}

// midBlock reports whether nextBlock paused inside a block.
func (f *inflater) midBlock() bool { return f.resume != resumeNone }

func (f *inflater) nextBlock() error {
	if r := f.resume; r != resumeNone {
		f.resume = resumeNone
		if r == resumeStored {
			return f.storedRest(f.storedLeft)
		}
		return f.huffmanBlock(f.top, f.hd)
	}
	if f.final {
		return io.EOF
	}
	for f.br.nb < 3 {
		if err := f.br.moreBits(); err != nil {
			return err
		}
	}
	f.final = f.br.b&1 == 1
	f.br.consume(1)
	typ := f.br.b & 3
	f.br.consume(2)
	switch typ {
	case 0:
		return f.dataBlock()
	case 1:
		return f.huffmanBlock(&fixedHuffmanDecoder, nil)
	case 2:
		if err := f.readHuffman(); err != nil {
			return err
		}
		return f.huffmanBlock(&f.h1, &f.h2)
	default:
		return flate.CorruptInputError(f.br.nextSrc)
	}
}

// nextBlockRec is nextBlock in byte output mode recording the block: its
// layout in r, its tokens in f.toks (rec set), and a dynamic header's bits,
// appended to hdr.
func (f *inflater) nextBlockRec(r *blockRec, hdr []byte) ([]byte, error) {
	if f.final {
		return hdr, io.EOF
	}
	r.start = f.br.bitPos
	r.tok0, r.out = len(f.toks), len(f.bw.out)
	h, err := f.br.readBits(3)
	if err != nil {
		return hdr, err
	}
	f.final = h&1 == 1
	r.final, r.typ = f.final, uint8(h>>1)
	switch r.typ {
	case 0:
		r.padBits = uint8(-f.br.bitPos & 7)
		pad, err := f.br.readBits(uint(r.padBits))
		if err != nil {
			return hdr, err
		}
		r.pad = uint8(pad)
		if err := f.dataBlock(); err != nil {
			return hdr, err
		}
		r.len = uint16(len(f.bw.out) - r.out)
	case 1:
		err = f.huffmanBlock(&fixedHuffmanDecoder, nil)
	case 2:
		if err := f.readHuffman(); err != nil {
			return hdr, err
		}
		r.hdr0, r.hdrBits = len(hdr), int(f.br.bitPos-r.start)
		if hdr, err = f.br.appendBits(hdr, r.start, f.br.bitPos); err != nil {
			return hdr, err
		}
		err = f.huffmanBlock(&f.h1, &f.h2)
	default:
		err = flate.CorruptInputError(f.br.nextSrc)
	}
	r.end, r.tok1 = f.br.bitPos, len(f.toks)
	return hdr, err
}

func (f *inflater) readHuffman() error {
	for f.br.nb < 14 {
		if err := f.br.moreBits(); err != nil {
			return err
		}
	}
	nlit := int(f.br.b&0x1F) + 257
	if nlit > maxNumLit {
		return flate.CorruptInputError(f.br.nextSrc)
	}
	f.br.consume(5)
	ndist := int(f.br.b&0x1F) + 1
	if ndist > maxNumDist {
		return flate.CorruptInputError(f.br.nextSrc)
	}
	f.br.consume(5)
	nclen := int(f.br.b&0xF) + 4
	if nclen > numCodes {
		return flate.CorruptInputError(f.br.nextSrc)
	}
	f.br.consume(4)

	for i := 0; i < nclen; i++ {
		for f.br.nb < 3 {
			if err := f.br.moreBits(); err != nil {
				return err
			}
		}
		f.codeBits[codeOrder[i]] = int(f.br.b & 0x7)
		f.br.consume(3)
	}
	for i := nclen; i < len(codeOrder); i++ {
		f.codeBits[codeOrder[i]] = 0
	}
	if !f.h1.init(f.codeBits[:], symRaw) {
		return flate.CorruptInputError(f.br.nextSrc)
	}

	for i, n := 0, nlit+ndist; i < n; {
		x, err := f.br.huffSym(&f.h1)
		if err != nil {
			return err
		}
		if x < 16 {
			f.litBits[i] = x
			i++
			continue
		}
		var rep int
		var nb uint
		var b int
		switch x {
		default:
			return flate.CorruptInputError(f.br.nextSrc)
		case 16:
			rep = 3
			nb = 2
			if i == 0 {
				return flate.CorruptInputError(f.br.nextSrc)
			}
			b = f.litBits[i-1]
		case 17:
			rep = 3
			nb = 3
			b = 0
		case 18:
			rep = 11
			nb = 7
			b = 0
		}
		for f.br.nb < nb {
			if err := f.br.moreBits(); err != nil {
				return err
			}
		}
		rep += int(f.br.b & (1<<nb - 1))
		f.br.consume(nb)
		if i+rep > n {
			return flate.CorruptInputError(f.br.nextSrc)
		}
		for j := 0; j < rep; j++ {
			f.litBits[i] = b
			i++
		}
	}
	if !f.h1.init(f.litBits[0:nlit], symLitLen) || !f.h2.init(f.litBits[nlit:nlit+ndist], symDist) {
		return flate.CorruptInputError(f.br.nextSrc)
	}
	if f.h1.min < f.litBits[256] {
		f.h1.min = f.litBits[256]
	}
	return nil
}

// huffmanBlock decodes one fixed or dynamic Huffman block. hd is nil for
// fixed distance codes. top and hd must be built with symLitLen and symDist. This loop handles one symbol at a time with full
// input checks; the fast loops take over while input and output have room.
func (f *inflater) huffmanBlock(top, hd *huffmanDecoder) error {
	if hd == nil {
		hd = &fixedDistDecoder
	}
	err := f.huffmanLoop(top, hd)
	if err == errPaused {
		f.resume, f.top, f.hd = resumeHuffman, top, hd
		return nil
	}
	return err
}

func (f *inflater) huffmanLoop(top, hd *huffmanDecoder) error {
	if f.copyLen > 0 {
		dist, length := f.copyDist, f.copyLen
		f.copyLen = 0
		if err := f.copyDict(dist, length); err != nil {
			return err
		}
	}
	for {
		var done bool
		var err error
		switch {
		case f.rec:
			done, err = f.fastTokens(top, hd)
		case f.bw != nil && f.unchecked:
			done, err = f.fastBytesUnsafe(top, hd)
		case f.bw != nil:
			done, err = f.fastBytes(top, hd)
		case f.unchecked:
			done, err = f.fastDictUnsafe(top, hd)
		default:
			done, err = f.fastDict(top, hd)
		}
		if err != nil {
			return err
		}
		if done {
			return f.flush()
		}
		v, err := f.br.huffSym(top)
		if err != nil {
			return err
		}
		switch {
		case v < 256:
			if f.rec {
				f.litRun++
			}
			if f.bw != nil {
				f.bw.literal(byte(v))
				if f.bw.litCount&255 == 0 && f.bw.maxOutReached() {
					return ErrTooLarge
				}
			} else {
				f.dict.writeByte(byte(v))
				if f.dict.availWrite() == 0 {
					if err := f.flushMid(); err != nil {
						return err
					}
				}
			}
			continue
		case v == 256:
			if f.rec {
				f.flushLitRun()
				f.toks = append(f.toks, EndOfBlock)
			}
			return f.flush()
		case v < lenFlag:
			return flate.CorruptInputError(f.br.nextSrc)
		}
		extra, err := f.br.readBits(uint(v>>9) & 7)
		if err != nil {
			return err
		}
		length := v&511 + int(extra)
		dv, err := f.br.huffSym(hd)
		if err != nil {
			return err
		}
		if dv&0x7fff == 0 {
			return flate.CorruptInputError(f.br.nextSrc)
		}
		if extra, err = f.br.readBits(uint(dv >> 15)); err != nil {
			return err
		}
		dist := dv&0x7fff + int(extra)
		if f.rec {
			t := MatchToken(length, dist)
			if length == 258 && v>>9&7 == 5 {
				t |= tokLong258
			}
			f.flushLitRun()
			f.toks = append(f.toks, t)
		}
		if f.bw != nil {
			if err := f.bw.copyMatch(dist, length); err != nil {
				return err
			}
			if f.bw.maxOutReached() {
				return ErrTooLarge
			}
			continue
		}
		if err := f.copyDict(dist, length); err != nil {
			return err
		}
	}
}

// copyDict copies a match within the dictionary, flushing at the wrap point.
func (f *inflater) copyDict(dist, length int) error {
	if dist > f.dict.histSize() {
		return flate.CorruptInputError(f.br.nextSrc)
	}
	for length > 0 {
		cnt := f.dict.tryWriteCopy(dist, length)
		if cnt == 0 {
			cnt = f.dict.writeCopy(dist, length)
		}
		if cnt == 0 {
			// Output buffer full.
			if err := f.flushMid(); err != nil {
				f.copyDist, f.copyLen = dist, length
				return err
			}
			continue
		}
		length -= cnt
		if f.dict.availWrite() == 0 {
			if err := f.flushMid(); err != nil {
				f.copyDist, f.copyLen = dist, length
				return err
			}
		}
	}
	return nil
}

func (f *inflater) dataBlock() error {
	f.br.alignToByte()
	ln, err := f.br.readBits(16)
	if err != nil {
		return err
	}
	nln, err := f.br.readBits(16)
	if err != nil {
		return err
	}
	n := int(ln)
	if uint16(nln) != uint16(^n) {
		return flate.CorruptInputError(f.br.nextSrc)
	}
	if f.bw != nil {
		f.bw.ensureCap(n)
		start := len(f.bw.out)
		f.bw.out = f.bw.out[:start+n]
		if err := f.br.readBytes(f.bw.out[start:]); err != nil {
			f.bw.out = f.bw.out[:start]
			return err
		}
		if f.bw.maxOutReached() {
			return ErrTooLarge
		}
		return nil
	}
	return f.storedRest(n)
}

// storedRest copies the remaining bytes of a stored block into the ring.
func (f *inflater) storedRest(remaining int) error {
	for remaining > 0 {
		space := f.dict.availWrite()
		if space == 0 {
			if err := f.flushMid(); err != nil {
				return f.pauseStored(err, remaining)
			}
			continue
		}
		take := min(space, remaining)
		if err := f.br.readBytes(f.dict.hist[f.dict.wrPos : f.dict.wrPos+take]); err != nil {
			return err
		}
		f.dict.wrPos += take
		remaining -= take
		if f.dict.availWrite() == 0 {
			if err := f.flushMid(); err != nil {
				return f.pauseStored(err, remaining)
			}
		}
	}
	return f.flush()
}

func (f *inflater) pauseStored(err error, remaining int) error {
	if err != errPaused {
		return err
	}
	if remaining > 0 {
		f.resume, f.storedLeft = resumeStored, remaining
	}
	return nil
}

//go:generate go run ./internal/genunsafe/cmd

// fastBytes decodes symbols into the byte writer while at least eight input
// bytes remain buffered, so one refill per symbol pair covers the longest
// length/distance sequence (48 bits). It returns done at end of block, and
// returns not done (state written back) when input runs short, leaving the
// rest to the checked loop.
func (f *inflater) fastBytes(hl, hd *huffmanDecoder) (done bool, err error) {
	br, bw := f.br, f.bw
	buf := br.buf[:br.bufLen]
	off := int(br.nextSrc - br.bufOff)
	if off < 0 {
		return false, nil
	}
	b, nb := br.b, br.nb
	out := bw.out
	// Matches into spans or the window take the byteWriter path; spanEnd is
	// the end of the last span, behind which sources are plain bytes.
	spanEnd := 0
	if n := len(bw.spans.spans); n > 0 {
		last := bw.spans.spans[n-1]
		spanEnd = int(last.dst + last.length)
	}
	var e uint32
	pre := false
	for off+8 <= len(buf) {
		if cap(out)-len(out) < 2*258 || len(out) > bw.maxOut {
			bw.out = out
			if len(out) > bw.maxOut {
				break
			}
			bw.ensureCap(2 * 258)
			out = bw.out
		}
		if !pre {
			b |= load64(buf, off) << nb
			take := (63 - nb) >> 3
			off += int(take)
			nb += take * 8
			e = hl.chunks[b&(huffmanNumChunks-1)]
		}
		pre = false
		if int32(e) < 0 {
			// Up to five root-table literals (<= 11 bits each) fit the
			// refill: nb >= 56 here. The loop top leaves room for them.
			out = append(out, byte(e>>huffmanValueShift))
			n := uint(e & huffmanCountMask)
			b >>= n
			nb -= n
			if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
				out = append(out, byte(e>>huffmanValueShift))
				n = uint(e & huffmanCountMask)
				b >>= n
				nb -= n
				if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
					out = append(out, byte(e>>huffmanValueShift))
					n = uint(e & huffmanCountMask)
					b >>= n
					nb -= n
					if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
						out = append(out, byte(e>>huffmanValueShift))
						n = uint(e & huffmanCountMask)
						b >>= n
						nb -= n
						if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
							out = append(out, byte(e>>huffmanValueShift))
							n = uint(e & huffmanCountMask)
							b >>= n
							nb -= n
						}
					}
				}
			}
			continue
		}
		n := uint(e & huffmanCountMask)
		if n > huffmanChunkBits {
			e = hl.links[e>>huffmanValueShift][(b>>huffmanChunkBits)&uint64(hl.linkMask)]
			n = uint(e & huffmanCountMask)
		}
		if n == 0 {
			err = errCorrupt
			break
		}
		saved := b
		t := uint(e >> totalShift)
		b >>= t
		nb -= t
		v := e >> huffmanValueShift & valueMask
		if v < 256 {
			out = append(out, byte(v))
			continue
		}
		if v == 256 {
			done = true
			break
		}
		if v < lenFlag {
			err = errCorrupt
			break
		}
		eb := uint(v>>9) & 7
		length := int(v&511) + int(saved>>n&(1<<eb-1))

		e = hd.chunks[b&(huffmanNumChunks-1)]
		n = uint(e & huffmanCountMask)
		if n > huffmanChunkBits {
			e = hd.links[e>>huffmanValueShift][(b>>huffmanChunkBits)&uint64(hd.linkMask)]
			n = uint(e & huffmanCountMask)
		}
		dv := e >> huffmanValueShift & valueMask
		if n == 0 || dv&0x7fff == 0 {
			err = errCorrupt
			break
		}
		saved = b
		t = uint(e >> totalShift)
		b >>= t
		nb -= t
		eb = uint(dv >> 15)
		dist := int(dv&0x7fff) + int(saved>>n&(1<<eb-1))

		pos := len(out)
		src := pos - dist
		if src < spanEnd || src < 0 {
			bw.out = out
			if err = bw.copyMatch(dist, length); err != nil {
				break
			}
			out = bw.out
			if n := len(bw.spans.spans); n > 0 {
				last := bw.spans.spans[n-1]
				spanEnd = int(last.dst + last.length)
			}
			continue
		}
		if off+8 <= len(buf) {
			b |= load64(buf, off) << nb
			take := (63 - nb) >> 3
			off += int(take)
			nb += take * 8
			e = hl.chunks[b&(huffmanNumChunks-1)]
			pre = true
		}
		// The loop top leaves 2*258 bytes of capacity, so word copies may
		// spill past the match into unused capacity. This is
		// lzCopy inlined by hand: the call costs ~10% on text.
		o := out[:pos+fastDictSlack]
		out = out[:pos+length]
		switch {
		case dist >= 8:
			// Most matches are short: three words unconditionally.
			store64(o, pos, load64(o, src))
			store64(o, pos+8, load64(o, src+8))
			store64(o, pos+16, load64(o, src+16))
			for i := 24; i < length; i += 8 {
				store64(o, pos+i, load64(o, src+i))
			}
		case dist == 1:
			w := uint64(o[src]) * 0x0101010101010101
			for i := 0; i < length; i += 8 {
				store64(o, pos+i, w)
			}
		default:
			for filled := copy(out[pos:], out[src:pos]); filled < length; {
				filled += copy(out[pos+filled:], out[pos:pos+filled])
			}
		}
	}
	br.b = b & (1<<nb - 1)
	br.nb = nb
	br.nextSrc = br.bufOff + int64(off)
	br.bitPos = br.nextSrc*8 - int64(nb)
	bw.out = out
	if err == errCorrupt {
		err = flate.CorruptInputError(br.nextSrc)
	}
	if err == nil && !done && len(out) > bw.maxOut {
		err = ErrTooLarge
	}
	return done, err
}

// fastTokens is fastBytes recording each token in f.toks, a run of
// literals as one tokLitRun.
func (f *inflater) fastTokens(hl, hd *huffmanDecoder) (done bool, err error) {
	br, bw := f.br, f.bw
	buf := br.buf[:br.bufLen]
	off := int(br.nextSrc - br.bufOff)
	if off < 0 {
		return false, nil
	}
	b, nb := br.b, br.nb
	out := bw.out
	toks, run := f.toks, f.litRun
	// Matches into spans or the window take the byteWriter path; spanEnd is
	// the end of the last span, behind which sources are plain bytes.
	spanEnd := 0
	if n := len(bw.spans.spans); n > 0 {
		last := bw.spans.spans[n-1]
		spanEnd = int(last.dst + last.length)
	}
	var e uint32
	pre := false
	for off+8 <= len(buf) {
		if cap(out)-len(out) < 2*258 || len(out) > bw.maxOut {
			bw.out = out
			if len(out) > bw.maxOut {
				break
			}
			bw.ensureCap(2 * 258)
			out = bw.out
		}
		if !pre {
			b |= load64(buf, off) << nb
			take := (63 - nb) >> 3
			off += int(take)
			nb += take * 8
			e = hl.chunks[b&(huffmanNumChunks-1)]
		}
		pre = false
		if int32(e) < 0 {
			// Up to five root-table literals (<= 11 bits each) fit the
			// refill: nb >= 56 here. The loop top leaves room for them.
			out = append(out, byte(e>>huffmanValueShift))
			run++
			n := uint(e & huffmanCountMask)
			b >>= n
			nb -= n
			if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
				out = append(out, byte(e>>huffmanValueShift))
				run++
				n = uint(e & huffmanCountMask)
				b >>= n
				nb -= n
				if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
					out = append(out, byte(e>>huffmanValueShift))
					run++
					n = uint(e & huffmanCountMask)
					b >>= n
					nb -= n
					if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
						out = append(out, byte(e>>huffmanValueShift))
						run++
						n = uint(e & huffmanCountMask)
						b >>= n
						nb -= n
						if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
							out = append(out, byte(e>>huffmanValueShift))
							run++
							n = uint(e & huffmanCountMask)
							b >>= n
							nb -= n
						}
					}
				}
			}
			continue
		}
		n := uint(e & huffmanCountMask)
		if n > huffmanChunkBits {
			e = hl.links[e>>huffmanValueShift][(b>>huffmanChunkBits)&uint64(hl.linkMask)]
			n = uint(e & huffmanCountMask)
		}
		if n == 0 {
			err = errCorrupt
			break
		}
		saved := b
		t := uint(e >> totalShift)
		b >>= t
		nb -= t
		v := e >> huffmanValueShift & valueMask
		if v < 256 {
			out = append(out, byte(v))
			run++
			continue
		}
		if v == 256 {
			done = true
			if run > 0 {
				toks, run = append(toks, tokLitRun|Token(run)), 0
			}
			toks = append(toks, EndOfBlock)
			break
		}
		if v < lenFlag {
			err = errCorrupt
			break
		}
		eb := uint(v>>9) & 7
		length := int(v&511) + int(saved>>n&(1<<eb-1))

		e = hd.chunks[b&(huffmanNumChunks-1)]
		n = uint(e & huffmanCountMask)
		if n > huffmanChunkBits {
			e = hd.links[e>>huffmanValueShift][(b>>huffmanChunkBits)&uint64(hd.linkMask)]
			n = uint(e & huffmanCountMask)
		}
		dv := e >> huffmanValueShift & valueMask
		if n == 0 || dv&0x7fff == 0 {
			err = errCorrupt
			break
		}
		saved = b
		t = uint(e >> totalShift)
		b >>= t
		nb -= t
		eb = uint(dv >> 15)
		dist := int(dv&0x7fff) + int(saved>>n&(1<<eb-1))
		tk := MatchToken(length, dist)
		if length == 258 && v>>9&7 == 5 {
			tk |= tokLong258
		}
		if run > 0 {
			toks, run = append(toks, tokLitRun|Token(run)), 0
		}
		toks = append(toks, tk)

		pos := len(out)
		src := pos - dist
		if src < spanEnd || src < 0 {
			bw.out = out
			if err = bw.copyMatch(dist, length); err != nil {
				break
			}
			out = bw.out
			if n := len(bw.spans.spans); n > 0 {
				last := bw.spans.spans[n-1]
				spanEnd = int(last.dst + last.length)
			}
			continue
		}
		if off+8 <= len(buf) {
			b |= load64(buf, off) << nb
			take := (63 - nb) >> 3
			off += int(take)
			nb += take * 8
			e = hl.chunks[b&(huffmanNumChunks-1)]
			pre = true
		}
		// The loop top leaves 2*258 bytes of capacity, so word copies may
		// spill past the match into unused capacity. This is
		// lzCopy inlined by hand: the call costs ~10% on text.
		o := out[:pos+fastDictSlack]
		out = out[:pos+length]
		switch {
		case dist >= 8:
			// Most matches are short: three words unconditionally.
			store64(o, pos, load64(o, src))
			store64(o, pos+8, load64(o, src+8))
			store64(o, pos+16, load64(o, src+16))
			for i := 24; i < length; i += 8 {
				store64(o, pos+i, load64(o, src+i))
			}
		case dist == 1:
			w := uint64(o[src]) * 0x0101010101010101
			for i := 0; i < length; i += 8 {
				store64(o, pos+i, w)
			}
		default:
			for filled := copy(out[pos:], out[src:pos]); filled < length; {
				filled += copy(out[pos+filled:], out[pos:pos+filled])
			}
		}
	}
	br.b = b & (1<<nb - 1)
	br.nb = nb
	br.nextSrc = br.bufOff + int64(off)
	br.bitPos = br.nextSrc*8 - int64(nb)
	bw.out = out
	f.toks, f.litRun = toks, run
	if err == errCorrupt {
		err = flate.CorruptInputError(br.nextSrc)
	}
	if err == nil && !done && len(out) > bw.maxOut {
		err = ErrTooLarge
	}
	return done, err
}

// fastDict is fastBytes for dictionary output. It stops fastDictSlack bytes
// short of the ring's end, so every symbol it decodes fits before the end
// with room for word-copy overshoot; the checked loop finishes the lap.
func (f *inflater) fastDict(hl, hd *huffmanDecoder) (done bool, err error) {
	br, dd := f.br, &f.dict
	buf := br.buf[:br.bufLen]
	off := int(br.nextSrc - br.bufOff)
	if off < 0 {
		return false, nil
	}
	b, nb := br.b, br.nb
	hist := dd.hist
	wrPos := dd.wrPos
	limit := len(hist) - fastDictSlack
	// pre: a match's copy refilled and looked up the next entry, so its
	// latency overlaps the copy.
	var e uint32
	pre := false
	for off+8 <= len(buf) && wrPos <= limit {
		if !pre {
			b |= load64(buf, off) << nb
			take := (63 - nb) >> 3
			off += int(take)
			nb += take * 8
			e = hl.chunks[b&(huffmanNumChunks-1)]
		}
		pre = false
		if int32(e) < 0 {
			// Up to five root-table literals (<= 11 bits each) fit the
			// refill: nb >= 56 here.
			store8(hist, wrPos, byte(e>>huffmanValueShift))
			n := uint(e & huffmanCountMask)
			b >>= n
			nb -= n
			if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
				store8(hist, wrPos+1, byte(e>>huffmanValueShift))
				n = uint(e & huffmanCountMask)
				b >>= n
				nb -= n
				if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
					store8(hist, wrPos+2, byte(e>>huffmanValueShift))
					n = uint(e & huffmanCountMask)
					b >>= n
					nb -= n
					if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
						store8(hist, wrPos+3, byte(e>>huffmanValueShift))
						n = uint(e & huffmanCountMask)
						b >>= n
						nb -= n
						if e = hl.chunks[b&(huffmanNumChunks-1)]; int32(e) < 0 {
							store8(hist, wrPos+4, byte(e>>huffmanValueShift))
							n = uint(e & huffmanCountMask)
							b >>= n
							nb -= n
							wrPos++
						}
						wrPos++
					}
					wrPos++
				}
				wrPos++
			}
			wrPos++
			continue
		}
		n := uint(e & huffmanCountMask)
		if n > huffmanChunkBits {
			e = hl.links[e>>huffmanValueShift][(b>>huffmanChunkBits)&uint64(hl.linkMask)]
			n = uint(e & huffmanCountMask)
		}
		if n == 0 {
			err = errCorrupt
			break
		}
		saved := b
		t := uint(e >> totalShift)
		b >>= t
		nb -= t
		v := e >> huffmanValueShift & valueMask
		if v < 256 {
			store8(hist, wrPos, byte(v))
			wrPos++
			continue
		}
		if v == 256 {
			done = true
			break
		}
		if v < lenFlag {
			err = errCorrupt
			break
		}
		eb := uint(v>>9) & 7
		length := int(v&511) + int(saved>>n&(1<<eb-1))

		e = hd.chunks[b&(huffmanNumChunks-1)]
		n = uint(e & huffmanCountMask)
		if n > huffmanChunkBits {
			e = hd.links[e>>huffmanValueShift][(b>>huffmanChunkBits)&uint64(hd.linkMask)]
			n = uint(e & huffmanCountMask)
		}
		dv := e >> huffmanValueShift & valueMask
		if n == 0 || dv&0x7fff == 0 {
			err = errCorrupt
			break
		}
		saved = b
		t = uint(e >> totalShift)
		b >>= t
		nb -= t
		eb = uint(dv >> 15)
		dist := int(dv&0x7fff) + int(saved>>n&(1<<eb-1))

		src, end := wrPos-dist, wrPos+length
		if src < 0 && dd.full && src+len(hist)+length <= len(hist) {
			// The source sits whole at the ring's end, more than length bytes
			// past the destination, so a forward word copy never reads bytes
			// it wrote.
			src += len(hist)
			o := hist[:cap(hist)]
			for i := 0; i < length; i += 8 {
				store64(o, wrPos+i, load64(o, src+i))
			}
			wrPos = end
			continue
		}
		if src < 0 {
			dd.wrPos = wrPos
			br.b, br.nb = b, nb
			br.nextSrc = br.bufOff + int64(off)
			err = f.copyDict(dist, length)
			wrPos = dd.wrPos
			if err != nil {
				break
			}
			continue
		}
		// lzCopy inlined by hand, as in fastBytes.
		if off+8 <= len(buf) {
			b |= load64(buf, off) << nb
			take := (63 - nb) >> 3
			off += int(take)
			nb += take * 8
			e = hl.chunks[b&(huffmanNumChunks-1)]
			pre = true
		}
		o := hist[:wrPos+fastDictSlack]
		switch {
		case dist >= 8:
			// Most matches are short: three words unconditionally.
			store64(o, wrPos, load64(o, src))
			store64(o, wrPos+8, load64(o, src+8))
			store64(o, wrPos+16, load64(o, src+16))
			for i := 24; i < length; i += 8 {
				store64(o, wrPos+i, load64(o, src+i))
			}
		case dist == 1:
			w := uint64(o[src]) * 0x0101010101010101
			for i := 0; i < length; i += 8 {
				store64(o, wrPos+i, w)
			}
		default:
			for filled := copy(hist[wrPos:end], hist[src:wrPos]); filled < length; {
				filled += copy(hist[wrPos+filled:end], hist[wrPos:wrPos+filled])
			}
		}
		wrPos = end
	}
	br.b = b & (1<<nb - 1)
	br.nb = nb
	br.nextSrc = br.bufOff + int64(off)
	br.bitPos = br.nextSrc*8 - int64(nb)
	dd.wrPos = wrPos
	if errors.Is(err, errCorrupt) {
		err = flate.CorruptInputError(br.nextSrc)
	}
	return done, err
}

// fastDictSlack is the longest match plus a word of copy overshoot, which
// also covers the three words a short match copies unconditionally.
const fastDictSlack = 258 + 8

var errCorrupt = errors.New("corrupt")

// lzCopy performs the LZ77 copy o[pos:pos+length] = o[src:...] (src < pos,
// overlap allowed). It may write up to 7 bytes past pos+length, so
// len(o) >= pos+length+8.
func lzCopy(o []byte, pos, src, length int) {
	switch dist := pos - src; {
	case dist >= 8:
		for i := 0; i < length; i += 8 {
			store64(o, pos+i, load64(o, src+i))
		}
	case dist == 1:
		w := uint64(o[src]) * 0x0101010101010101
		for i := 0; i < length; i += 8 {
			store64(o, pos+i, w)
		}
	default:
		end := pos + length
		for filled := copy(o[pos:end], o[src:pos]); filled < length; {
			filled += copy(o[pos+filled:end], o[pos:pos+filled])
		}
	}
}
