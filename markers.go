package gzip

import (
	"fmt"
	"sync"
)

const (
	// markerBase is added to a window index to form a marker value in the
	// uint16 symbol buffer. Literal bytes are 0..255; markers are in
	// [markerBase, markerBase+maxMatchOffset).
	markerBase = maxMatchOffset // 32768

	maxPooledMarkerCap = 4 << 20 // uint16 elements (8 MiB)
	maxPooledOutCap    = 8 << 20 // bytes
)

var (
	markerPool = sync.Pool{New: func() any { return new(markerBuffer) }}
	outPool    = sync.Pool{New: func() any { return new([]byte) }}
	bitBufPool = sync.Pool{New: func() any { return new([]byte) }}
)

// markerBuffer accumulates decoded symbols using the rapidgzip marker
// scheme: literals are stored as 0..255, back-references that reach before
// the chunk start are stored as markerBase + window index.
type markerBuffer struct {
	data      []uint16
	hasMarker bool
}

func newMarkerBuffer(capacity int) *markerBuffer {
	m := markerPool.Get().(*markerBuffer)
	m.data = m.data[:0]
	m.hasMarker = false
	if cap(m.data) < capacity {
		m.data = make([]uint16, 0, capacity)
	}
	return m
}

func releaseMarkerBuffer(m *markerBuffer) {
	if m == nil || cap(m.data) > maxPooledMarkerCap {
		return
	}
	m.data = m.data[:0]
	m.hasMarker = false
	markerPool.Put(m)
}

func (m *markerBuffer) writeLiteral(b byte) {
	m.data = append(m.data, uint16(b))
}

// ensureCap grows the marker buffer to hold at least n more symbols.
func (m *markerBuffer) ensureCap(extra int) {
	if cap(m.data)-len(m.data) >= extra {
		return
	}
	need := len(m.data) + extra
	newCap := cap(m.data) * 2
	if newCap < need {
		newCap = need
	}
	nd := make([]uint16, len(m.data), newCap)
	copy(nd, m.data)
	m.data = nd
}

// copyMatch appends length symbols copied from dist bytes back in the output.
// Sources inside the output copy their symbols (propagating markers);
// sources before the chunk start become markers into the preceding window.
// For a full 32 KiB window, source absolute position p < 0 maps to window
// index 32768 + p.
func (m *markerBuffer) copyMatch(dist, length int) error {
	n := len(m.data)
	if dist <= 0 {
		return fmt.Errorf("%w: invalid match distance %d", ErrCorrupt, dist)
	}
	if dist > maxMatchOffset {
		return fmt.Errorf("%w: match distance %d exceeds window", ErrCorrupt, dist)
	}
	if dist > n {
		// The match reaches into the preceding window. Emit literal marker
		// symbols for the leading part, then copy the internal part.
		pre := dist - n
		if pre > length {
			pre = length
		}
		first := maxMatchOffset + n - dist
		if first < 0 {
			return fmt.Errorf("%w: match reaches before window start", ErrCorrupt)
		}
		m.ensureCap(length)
		m.hasMarker = true
		for i := 0; i < pre; i++ {
			m.data = append(m.data, uint16(markerBase+first+i))
		}
		length -= pre
		n = len(m.data)
		if length == 0 {
			return nil
		}
		// Continue with internal source starting at output position 0.
		dist = n
	}
	if length == 0 {
		return nil
	}
	// Internal copy: source is [n-dist, n). Handle overlap by copying only
	// as much as is currently available per step; each step can double.
	m.ensureCap(length)
	srcStart := len(m.data) - dist
	rem := length
	for rem > 0 {
		avail := len(m.data) - srcStart
		c := rem
		if c > avail {
			c = avail
		}
		start := len(m.data)
		m.data = append(m.data, m.data[srcStart:srcStart+c]...)
		if !m.hasMarker {
			for _, v := range m.data[start:] {
				if v >= markerBase {
					m.hasMarker = true
					break
				}
			}
		}
		rem -= c
	}
	return nil
}

// hasMarkers reports whether any symbol is a window marker.
func (m *markerBuffer) hasMarkers() bool {
	return m.hasMarker
}

// applyWindow replaces all marker symbols using the preceding 32 KiB window
// (chronological order, oldest first), appending the result to dst. For a
// partial window (fewer than 32 KiB decoded before the chunk), the window is
// left-aligned in a 32 KiB buffer so marker indices near 32768 resolve
// correctly.
func (m *markerBuffer) applyWindow(window []byte, dst []byte) ([]byte, error) {
	if len(window) > maxMatchOffset {
		window = window[len(window)-maxMatchOffset:]
	}
	validStart := maxMatchOffset - len(window)
	start := len(dst)
	if cap(dst)-start < len(m.data) {
		grown := make([]byte, start, start+len(m.data)+start/2)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+len(m.data)]
	out := dst[start:]
	if !m.hasMarker {
		for i, v := range m.data {
			out[i] = byte(v)
		}
		return dst, nil
	}
	for i, v := range m.data {
		if v < 256 {
			out[i] = byte(v)
			continue
		}
		idx := int(v) - markerBase
		if idx < 0 || idx >= maxMatchOffset || idx < validStart {
			return dst[:start], fmt.Errorf("%w: unresolved marker %d (window %d)", ErrCorrupt, idx, len(window))
		}
		out[i] = window[idx-validStart]
	}
	return dst, nil
}
