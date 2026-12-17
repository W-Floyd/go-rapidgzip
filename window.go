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
		fw.Close()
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
			fr.Close()
			return nil, fmt.Errorf("%w: compressed window: %v", ErrIndexCorrupt, err)
		}
		fr.Close()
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

// usedWindowIndices returns the sorted unique window indices referenced by
// markers in m.data. It is empty when the buffer has no markers.
func (m *markerBuffer) usedWindowIndices() []uint16 {
	if m == nil || !m.hasMarkers() {
		return nil
	}
	var used []uint16
	for _, v := range m.data {
		if v >= markerBase {
			used = append(used, v-markerBase)
		}
	}
	slices.Sort(used)
	return slices.Compact(used)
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
	if len(p.Window) >= 4 && (string(p.Window[:4]) == windowMagicDeflate || string(p.Window[:4]) == windowMagicSparse) {
		return decompressWindow(p.Window, ix.WindowSize)
	}
	return denseWindow(p.Window, ix.WindowSize), nil
}
