package gzip

import (
	"encoding/binary"
	"io"
)

// finder.go contains heuristics for finding candidate deflate block starts
// in a compressed gzip member. Candidates are validated by parsing their
// block header and, for speculative parallel work, by checking that the
// decoded result ends at another plausible boundary.

// bitSlice is a lightweight LSB-first bit reader over an in-memory slice.
// Bit positions are relative to the slice start.
type bitSlice struct {
	data []byte
	pos  int // bit position
}

// peekBits returns n LSB-first bits at the current position without
// consuming them.
func (b *bitSlice) peekBits(n uint) (uint32, bool) {
	if n > 32 {
		return 0, false
	}
	byteIdx := b.pos >> 3
	shift := uint(b.pos & 7)
	if byteIdx < 0 || byteIdx >= len(b.data) {
		return 0, false
	}
	if byteIdx+8 <= len(b.data) {
		val := binary.LittleEndian.Uint64(b.data[byteIdx:])
		return uint32((val >> shift) & (uint64(1)<<n - 1)), true
	}
	var val uint64
	avail := len(b.data) - byteIdx
	for i := 0; i < avail; i++ {
		val |= uint64(b.data[byteIdx+i]) << uint(8*i)
	}
	if int(n)+int(shift) > avail*8 {
		return 0, false
	}
	return uint32((val >> shift) & (uint64(1)<<n - 1)), true
}

func (b *bitSlice) readBits(n uint) (uint32, bool) {
	v, ok := b.peekBits(n)
	if !ok {
		return 0, false
	}
	b.pos += int(n)
	return v, true
}

func (b *bitSlice) alignToByte() {
	if r := b.pos & 7; r != 0 {
		b.pos += 8 - r
	}
}

func reverseBits16(v uint16) uint16 {
	v = (v&0x5555)<<1 | (v&0xAAAA)>>1
	v = (v&0x3333)<<2 | (v&0xCCCC)>>2
	v = (v&0x0F0F)<<4 | (v&0xF0F0)>>4
	v = (v&0x00FF)<<8 | (v&0xFF00)>>8
	return v
}

// canonicalCodeCheck reports whether the given code lengths form a complete
// (or single-code) prefix code compatible with RFC 1951.
func canonicalCodeCheck(lengths []int, maxAllowed int) bool {
	var count [16]int
	used := 0
	max := 0
	for _, n := range lengths {
		if n < 0 || n > maxAllowed {
			return false
		}
		if n == 0 {
			continue
		}
		count[n]++
		used++
		if n > max {
			max = n
		}
	}
	if used == 0 {
		return true
	}
	if used == 1 {
		return max == 1
	}
	code := 0
	for n := 1; n <= max; n++ {
		code <<= 1
		code += count[n]
		if code > 1<<uint(n) {
			return false
		}
	}
	return code == 1<<uint(max)
}

// checkDeflateHeader returns true if a valid-looking dynamic or stored
// deflate block header starts at bit position pos in data. Fixed blocks
// cannot be validated cheaply and are rejected.
func checkDeflateHeader(data []byte, pos int) bool {
	if pos < 0 || pos+3 > len(data)*8 {
		return false
	}
	b := bitSlice{data: data, pos: pos}
	hdr, ok := b.readBits(3)
	if !ok {
		return false
	}
	// Grid candidates are interior block starts; a final block (BFINAL=1)
	// can only legitimately start at the end of a member, so treat it as a
	// false positive here. Without this, random bit positions with BFINAL=1
	// and a plausible dynamic header decode one tiny block and look valid.
	if hdr&1 != 0 {
		return false
	}
	typ := hdr >> 1
	switch typ {
	case 0:
		b.alignToByte()
		ln, ok1 := b.readBits(16)
		nln, ok2 := b.readBits(16)
		return ok1 && ok2 && uint16(nln) == uint16(^ln)
	case 2:
		return checkDynamicHeader(&b)
	default:
		return false
	}
}

func checkDynamicHeader(b *bitSlice) bool {
	vals, ok := b.readBits(14)
	if !ok {
		return false
	}
	nlit := int(vals&0x1F) + 257
	ndist := int(vals>>5&0x1F) + 1
	nclen := int(vals>>10&0xF) + 4
	if nlit > maxNumLit || ndist > maxNumDist || nclen > numCodes {
		return false
	}
	var preLens [numCodes]int
	for i := 0; i < nclen; i++ {
		v, ok := b.readBits(3)
		if !ok {
			return false
		}
		preLens[codeOrder[i]] = int(v)
	}
	if !canonicalCodeCheck(preLens[:], 7) {
		return false
	}

	var count [8]int
	maxLen := 0
	for _, n := range preLens {
		if n > 0 {
			count[n]++
			if n > maxLen {
				maxLen = n
			}
		}
	}
	if maxLen == 0 {
		return false
	}
	var nextcode [8]int
	code := 0
	for n := 1; n <= maxLen; n++ {
		code = (code + count[n-1]) << 1
		nextcode[n] = code
	}
	tableSize := 1 << uint(maxLen)
	var table [128]uint16
	for sym, n := range preLens {
		if n == 0 {
			continue
		}
		c := nextcode[n]
		nextcode[n]++
		rev := int(reverseBits16(uint16(c)) >> uint(16-n))
		entry := uint16(sym)<<4 | uint16(n)
		for off := rev; off < tableSize; off += 1 << uint(n) {
			table[off] = entry
		}
	}
	mask := uint32(tableSize - 1)
	decodeSym := func() (int, bool) {
		v, ok := b.peekBits(uint(maxLen))
		if !ok {
			return 0, false
		}
		e := table[v&mask]
		n := int(e & 0xF)
		if n == 0 {
			return 0, false
		}
		b.pos += n
		return int(e >> 4), true
	}

	var litLen [maxNumLit + maxNumDist]int
	total := nlit + ndist
	for i := 0; i < total; {
		x, ok := decodeSym()
		if !ok {
			return false
		}
		switch {
		case x < 16:
			litLen[i] = x
			i++
		case x == 16:
			if i == 0 {
				return false
			}
			rb, ok := b.readBits(2)
			if !ok {
				return false
			}
			rep := 3 + int(rb)
			if i+rep > total {
				return false
			}
			prev := litLen[i-1]
			for j := 0; j < rep; j++ {
				litLen[i] = prev
				i++
			}
		case x == 17:
			rb, ok := b.readBits(3)
			if !ok {
				return false
			}
			rep := 3 + int(rb)
			if i+rep > total {
				return false
			}
			i += rep
		case x == 18:
			rb, ok := b.readBits(7)
			if !ok {
				return false
			}
			rep := 11 + int(rb)
			if i+rep > total {
				return false
			}
			i += rep
		default:
			return false
		}
	}
	if nlit <= 256 || litLen[256] == 0 {
		return false
	}
	if !canonicalCodeCheck(litLen[:nlit], 15) {
		return false
	}
	if !canonicalCodeCheck(litLen[nlit:total], 15) {
		return false
	}
	return true
}

// checkDeflateHeaderAt checks for a valid-looking block header at an
// absolute bit position by reading a small window around it from ra.
func checkDeflateHeaderAt(ra io.ReaderAt, size, bitPos int64) bool {
	if bitPos < 0 || (size >= 0 && bitPos+64 > size*8) {
		return false
	}
	startByte := bitPos >> 3
	if startByte < 0 {
		return false
	}
	buf := make([]byte, 4096)
	n, err := ra.ReadAt(buf, startByte)
	if n < 6 && (size < 0 || startByte+int64(n) < size) {
		// Allow short read near EOF for io.ReaderAt implementations that
		// return n>0 with io.EOF.
		if err != nil && err != io.EOF {
			return false
		}
	}
	if n < 4 {
		return false
	}
	return checkDeflateHeader(buf[:n], int(bitPos-startByte*8))
}

// findCandidateFrom scans bit by bit from relStart up to relLimit in data
// (bit offsets relative to data[0]) for the first valid-looking dynamic or
// stored block header.
func findCandidateFrom(data []byte, relStart, relLimit int) (int, bool) {
	if relStart < 0 {
		relStart = 0
	}
	if relLimit <= relStart || relLimit > len(data)*8 {
		relLimit = len(data) * 8
	}
	pos := relStart
	for pos < relLimit {
		byteIdx := pos >> 3
		if byteIdx+8 <= len(data) {
			// Load one 64-bit word per source byte and reject the 3-bit
			// headers that cannot pass checkDeflateHeader (BFINAL=1 or
			// BTYPE 1/3) with a shift mask before touching bitSlice.
			v := binary.LittleEndian.Uint64(data[byteIdx:])
			bitOff := uint(pos & 7)
			for ; bitOff < 8 && pos < relLimit; bitOff++ {
				if (v>>bitOff)&3 == 0 && checkDeflateHeader(data, pos) {
					return pos, true
				}
				pos++
			}
			continue
		}
		for ; pos < relLimit; pos++ {
			if checkDeflateHeader(data, pos) {
				return pos, true
			}
		}
	}
	return 0, false
}

// findCandidate searches from absBit forward for a valid-looking deflate
// block header, reading compressed windows from ra. It returns the absolute
// bit offset. maxBits bounds the scan distance.
func findCandidate(ra io.ReaderAt, size, absBit, maxBits int64) (int64, bool) {
	return findCandidateBuf(ra, size, absBit, maxBits, nil)
}

// findCandidateBuf is findCandidate reusing scratch for the read window.
func findCandidateBuf(ra io.ReaderAt, size, absBit, maxBits int64, scratch []byte) (int64, bool) {
	end := size * 8
	if size < 0 {
		end = absBit + maxBits
		if maxBits <= 0 {
			end = 1<<62 - 1
		}
	} else if maxBits > 0 && absBit+maxBits < end {
		end = absBit + maxBits
	}
	const winBytes = 4096
	const lookahead = 64
	// Per-bit scan is expensive; restrict candidates to block boundaries at
	// or near byte boundaries? No: deflate block starts can be at any bit.
	for bit := absBit; bit < end; {
		byteStart := bit >> 3
		nRead := winBytes + lookahead
		if size >= 0 && int64(nRead) > size-byteStart {
			nRead = int(size - byteStart)
		}
		if nRead <= 0 {
			return 0, false
		}
		var buf []byte
		if cap(scratch) >= nRead {
			buf = scratch[:nRead]
		} else {
			buf = make([]byte, nRead)
		}
		n, err := ra.ReadAt(buf, byteStart)
		if n > 0 {
			buf = buf[:n]
		} else {
			if err != nil && err != io.EOF {
				return 0, false
			}
			buf = nil
		}
		relStart := int(bit - byteStart*8)
		relLimit := winBytes * 8
		if len(buf)*8 < relLimit {
			relLimit = len(buf) * 8
		}
		if relStart < relLimit {
			if rel, ok := findCandidateFrom(buf, relStart, relLimit); ok {
				return byteStart*8 + int64(rel), true
			}
		}
		nextBit := byteStart*8 + winBytes*8
		if nextBit <= bit {
			return 0, false
		}
		bit = nextBit
	}
	return 0, false
}
