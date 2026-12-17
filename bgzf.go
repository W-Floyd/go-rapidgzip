package gzip

import (
	"fmt"
	"hash/crc32"
	"io"
)

// bgzfBlock describes one BGZF block: a standalone gzip member whose "BC"
// extra subfield stores the total block length minus one.
type bgzfBlock struct {
	off        int64 // compressed offset of this block's gzip header
	deflateOff int64 // compressed offset of the first deflate byte
	blockEnd   int64 // compressed offset just past the block (including trailer)
	uncmp      int64 // uncompressed offset of this block's first byte
}

// parseBGZFBlockSize scans gzip extra subfields for a BGZF "BC" subfield
// (SI1='B', SI2='C', SLEN==2) and returns BSIZE+1, the total block size.
func parseBGZFBlockSize(extra []byte) (int, bool) {
	for len(extra) >= 4 {
		slen := int(le.Uint16(extra[2:4]))
		if slen > len(extra)-4 {
			return 0, false
		}
		if extra[0] == 'B' && extra[1] == 'C' && slen == 2 {
			if len(extra) < 6 {
				return 0, false
			}
			return int(le.Uint16(extra[4:6])) + 1, true
		}
		extra = extra[4+slen:]
	}
	return 0, false
}

// isBGZFHeader parses the gzip member header at off and, when it contains a
// valid BGZF "BC" extra subfield, returns the header, the deflate start
// offset, the block length in bytes, and ok=true.
func isBGZFHeader(ra io.ReaderAt, size int64, off int64) (Header, int64, int, bool) {
	hdr, deflateOff, err := parseMemberHeader(ra, size, off)
	if err != nil {
		return Header{}, 0, 0, false
	}
	blockLen, ok := parseBGZFBlockSize(hdr.Extra)
	if !ok {
		return hdr, deflateOff, 0, false
	}
	return hdr, deflateOff, blockLen, true
}

// buildBGZFTable validates and returns the block table for a BGZF file. It
// returns (nil, false, nil) when the input does not start with a BGZF block.
// Block sizes, headers, trailers, and uncompressed offsets come from each
// block's ISIZE trailer; full CRC validation happens during decoding.
func buildBGZFTable(ra io.ReaderAt, size int64) ([]bgzfBlock, bool, error) {
	if size <= 0 {
		return nil, false, nil
	}
	_, deflateOff, blockLen, ok := isBGZFHeader(ra, size, 0)
	if !ok {
		return nil, false, nil
	}
	blocks := make([]bgzfBlock, 0, size/0x10000+1)
	var uncmp int64
	off := int64(0)
	firstDeflate, firstLen := deflateOff, blockLen
	for off < size {
		var (
			defOff int64
			blen   int
		)
		if off == 0 {
			defOff, blen = firstDeflate, firstLen
		} else {
			_, d, l, has := isBGZFHeader(ra, size, off)
			if !has {
				// Trailing zero padding after the last BGZF block.
				rest := make([]byte, size-off)
				if _, err := ra.ReadAt(rest, off); err != nil && err != io.EOF {
					return nil, true, err
				}
				for _, b := range rest {
					if b != 0 {
						return nil, true, fmt.Errorf("%w: invalid BGZF block at offset %d", ErrCorrupt, off)
					}
				}
				break
			}
			defOff, blen = d, l
		}
		if blen < 26 {
			return nil, true, fmt.Errorf("%w: BGZF block length %d too small at %d", ErrCorrupt, blen, off)
		}
		end := off + int64(blen)
		if end > size || end <= off {
			return nil, true, fmt.Errorf("%w: BGZF block at %d has invalid length %d (size %d)", ErrCorrupt, off, blen, size)
		}
		if end-8 < defOff {
			return nil, true, fmt.Errorf("%w: BGZF block at %d has no deflate stream", ErrCorrupt, off)
		}
		var foot [8]byte
		if _, err := ra.ReadAt(foot[:], end-8); err != nil {
			return nil, true, io.ErrUnexpectedEOF
		}
		isize := int64(le.Uint32(foot[4:8]))
		if isize > 1<<26 {
			return nil, true, fmt.Errorf("%w: BGZF block at %d has implausible ISIZE %d", ErrCorrupt, off, isize)
		}
		blocks = append(blocks, bgzfBlock{off: off, deflateOff: defOff, blockEnd: end, uncmp: uncmp})
		uncmp += isize
		off = end
	}
	return blocks, true, nil
}

// verifyBGZFBlock decodes one standalone BGZF block and validates its CRC32
// and ISIZE trailer. The deflate stream must span [defOff, end-8).
func verifyBGZFBlock(ra io.ReaderAt, defOff, end int64) (int64, error) {
	if end-8 <= defOff {
		return 0, fmt.Errorf("%w: BGZF block too short", ErrCorrupt)
	}
	ch := decodeSegment(ra, end-8, defOff*8, 0, 0, false)
	if ch.err != nil {
		return 0, fmt.Errorf("%w: BGZF block: %v", ErrCorrupt, ch.err)
	}
	if !ch.final {
		return 0, fmt.Errorf("%w: BGZF block deflate stream does not end at declared block end", ErrCorrupt)
	}
	if (ch.endBit+7)/8 != end-8 {
		return 0, fmt.Errorf("%w: BGZF block deflate stream ends at %d, want trailer at %d", ErrCorrupt, (ch.endBit+7)/8, end-8)
	}
	if ch.markers.hasMarkers() {
		return 0, fmt.Errorf("%w: BGZF block references previous window", ErrCorrupt)
	}
	out := make([]byte, len(ch.markers.data))
	for i, v := range ch.markers.data {
		if v >= 256 {
			return 0, fmt.Errorf("%w: invalid symbol %d", ErrCorrupt, v)
		}
		out[i] = byte(v)
	}
	releaseMarkerBuffer(ch.markers)
	var foot [8]byte
	if _, err := ra.ReadAt(foot[:], end-8); err != nil {
		return 0, io.ErrUnexpectedEOF
	}
	if le.Uint32(foot[0:4]) != crc32.ChecksumIEEE(out) || le.Uint32(foot[4:8]) != uint32(len(out)) {
		return 0, ErrChecksum
	}
	return int64(len(out)), nil
}

// buildBGZFIndex returns a windowless index with a point at each selected
// BGZF block start (spacing permitting). Every block is fully validated.
func buildBGZFIndex(ra io.ReaderAt, size int64, opts Options) (*Index, error) {
	blocks, ok, err := buildBGZFTable(ra, size)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: not BGZF", ErrHeader)
	}
	ws := opts.WindowSize
	if ws <= 0 {
		ws = maxMatchOffset
	}
	spacing := opts.IndexSpacing
	if spacing <= 0 {
		spacing = 1 << 20
	}
	ix := &Index{
		CompressedSize: size,
		Spacing:        spacing,
		WindowSize:     ws,
	}
	var (
		uncmp     int64
		lastPoint int64 = -1
	)
	for _, b := range blocks {
		n, err := verifyBGZFBlock(ra, b.deflateOff, b.blockEnd)
		if err != nil {
			return nil, err
		}
		if lastPoint < 0 || uncmp-lastPoint >= int64(spacing) {
			addCheckpoint(ix, b.deflateOff*8, uncmp, nil)
			lastPoint = uncmp
		}
		uncmp += n
	}
	ix.UncompressedSize = uncmp
	return ix, nil
}
