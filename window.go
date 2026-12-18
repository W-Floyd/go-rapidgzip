package gzip

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
)

const (
	windowMagicDeflate = "GWZ1"
	windowMagicSparse  = "GWS1"
)

// denseWindow left-aligns a window of at most windowSize bytes into a
// windowSize buffer. A nil window stays nil.
func denseWindow(window []byte, windowSize int) []byte {
	if window == nil {
		return nil
	}
	if len(window) > windowSize {
		window = window[len(window)-windowSize:]
	}
	w := make([]byte, windowSize)
	copy(w[windowSize-len(window):], window)
	return w
}

// compressWindow encodes a dense window using deflate with a deterministic
// header ("GWZ1" + uint32 uncompressed length) followed by a flate level-1
// stream. It returns nil for a nil window.
func compressWindow(w []byte) []byte {
	if w == nil {
		return nil
	}
	var out bytes.Buffer
	out.WriteString(windowMagicDeflate)
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(w)))
	out.Write(hdr[:])
	fw, err := flate.NewWriter(&out, flate.BestSpeed)
	if err != nil {
		return nil
	}
	if _, err := fw.Write(w); err != nil {
		_ = fw.Close()
		return nil
	}
	if err := fw.Close(); err != nil {
		return nil
	}
	return out.Bytes()
}

// sparseWindowFromUsed encodes only the window positions referenced by
// markers: "GWS1" + uint16 windowSize + uint32 count + (uint16 index, byte)
// pairs. Positions not listed are zero in the expanded window and are never
// referenced by markers.
func sparseWindowFromUsed(window []byte, used []uint16) []byte {
	ws := len(window)
	if ws == 0 {
		return nil
	}
	used = slices.Clone(used)
	slices.Sort(used)
	used = slices.Compact(used)
	var out bytes.Buffer
	out.WriteString(windowMagicSparse)
	var hdr [6]byte
	binary.LittleEndian.PutUint16(hdr[0:2], uint16(ws))
	binary.LittleEndian.PutUint32(hdr[2:6], uint32(len(used)))
	out.Write(hdr[:])
	var pair [3]byte
	for _, idx := range used {
		if int(idx) >= ws {
			continue
		}
		binary.LittleEndian.PutUint16(pair[0:2], idx)
		pair[2] = window[idx]
		out.Write(pair[:])
	}
	return out.Bytes()
}

// decompressWindow decodes an encoded window ("GWZ1" or "GWS1") into a dense
// window of length <= windowSize. Bytes without a known magic are treated as
// an already-dense window and returned unchanged.
func decompressWindow(b []byte, windowSize int) ([]byte, error) {
	if len(b) >= 4 && string(b[:4]) == windowMagicDeflate {
		if len(b) < 8 {
			return nil, fmt.Errorf("%w: truncated compressed window", ErrIndexCorrupt)
		}
		n := int(binary.LittleEndian.Uint32(b[4:8]))
		if n < 0 || n > windowSize {
			return nil, fmt.Errorf("%w: compressed window length %d > %d", ErrIndexCorrupt, n, windowSize)
		}
		fr := flate.NewReader(bytes.NewReader(b[8:]))
		out := make([]byte, n)
		if _, err := io.ReadFull(fr, out); err != nil {
			_ = fr.Close()
			return nil, fmt.Errorf("%w: compressed window: %v", ErrIndexCorrupt, err)
		}
		_ = fr.Close()
		return out, nil
	}
	if len(b) >= 4 && string(b[:4]) == windowMagicSparse {
		if len(b) < 10 {
			return nil, fmt.Errorf("%w: truncated sparse window", ErrIndexCorrupt)
		}
		ws := int(binary.LittleEndian.Uint16(b[4:6]))
		if ws <= 0 || ws > windowSize {
			return nil, fmt.Errorf("%w: sparse window size %d > %d", ErrIndexCorrupt, ws, windowSize)
		}
		count := int(binary.LittleEndian.Uint32(b[6:10]))
		if count < 0 || count > ws || 10+count*3 > len(b) {
			return nil, fmt.Errorf("%w: sparse window count %d invalid", ErrIndexCorrupt, count)
		}
		out := make([]byte, ws)
		p := b[10:]
		for i := 0; i < count; i++ {
			idx := int(binary.LittleEndian.Uint16(p[0:2]))
			if idx >= ws {
				return nil, fmt.Errorf("%w: sparse window index %d >= %d", ErrIndexCorrupt, idx, ws)
			}
			out[idx] = p[2]
			p = p[3:]
		}
		return out, nil
	}
	return b, nil
}

// fillUsage computes UsedWindow for every point with a window and none yet:
// the window bytes the matches in the first maxMatchOffset bytes decoded from
// the point reach back to, found by decoding from it with no window. It
// depends on the stream alone, never on how a decode split it, so sparse
// windows are deterministic.
func (ix *Index) fillUsage(ra io.ReaderAt, size int64) error {
	shift := ix.WindowSize - maxMatchOffset
	for i := range ix.Points {
		p := &ix.Points[i]
		if p.Window == nil || p.UsedWindow != nil {
			continue
		}
		ch := decodeSegmentScratch(ra, size, pointBitPos(p), 0, maxMatchOffset, 0, marksNone, nil)
		used, err := ch.spans.usedWindowIndices(), ch.err
		releaseChunk(ch)
		if err != nil {
			return fmt.Errorf("window usage at point %d: %w", i, err)
		}
		u := make([]uint16, len(used))
		for j, w := range used {
			u[j] = uint16(int(w) + shift)
		}
		p.UsedWindow = u
	}
	return nil
}

const sparseHeaderSize = 10 // "GWS1", uint16 window size, uint32 count

// sparseUsed returns the indices a well-formed sparse window lists, or nil
// for another encoding.
func sparseUsed(b []byte) []uint16 {
	if len(b) < sparseHeaderSize || string(b[:4]) != windowMagicSparse {
		return nil
	}
	count := int(binary.LittleEndian.Uint32(b[6:10]))
	used := make([]uint16, 0, count)
	for p := b[sparseHeaderSize:]; len(p) >= 3 && len(used) < count; p = p[3:] {
		used = append(used, binary.LittleEndian.Uint16(p[0:2]))
	}
	return used
}

// decodeStoredWindow decodes a sparse index's stored window to a dense one,
// with the indices it lists if sparse: kept, so that writing the index again
// gives the same bytes.
func decodeStoredWindow(enc []byte, windowSize int) ([]byte, []uint16, error) {
	dec, err := decompressWindow(enc, windowSize)
	if err != nil {
		return nil, nil, err
	}
	shift := 0
	if len(dec) < windowSize {
		shift = windowSize - len(dec)
		dec = denseWindow(dec, windowSize)
	}
	used := sparseUsed(enc)
	for j := range used {
		used[j] += uint16(shift)
	}
	return dec, used, nil
}

// encodedMagic reports whether a dense window would read back as an encoded
// one in a sparse index.
func encodedMagic(w []byte) bool {
	return len(w) >= 4 && (string(w[:4]) == windowMagicDeflate || string(w[:4]) == windowMagicSparse)
}

// WindowAt returns the dense window for point i, decoding compressed storage
// if needed. It returns nil for a windowless point.
func (ix *Index) WindowAt(i int) ([]byte, error) {
	if ix == nil || i < 0 || i >= len(ix.Points) {
		return nil, fmt.Errorf("%w: point index %d out of range", ErrIndexCorrupt, i)
	}
	p := &ix.Points[i]
	if p.Window == nil {
		return nil, nil
	}
	// Windows in memory are plain text: ReadIndex decodes encoded ones.
	return denseWindow(p.Window, ix.WindowSize), nil
}
