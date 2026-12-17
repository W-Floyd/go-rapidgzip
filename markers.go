package gzip

import (
	"fmt"
	"slices"
	"sync"
)

// A window index win addresses byte win of the left-aligned 32 KiB window
// preceding a chunk: relative to chunk output position n, a source at
// chunk-relative position p = n-dist maps to win = maxMatchOffset + p.
const (
	maxPooledOutCap  = 8 << 20 // bytes
	maxPooledSpanCap = 1 << 18 // spans
)

// outFree is a bounded LIFO free list for chunk output buffers. Unlike
// sync.Pool it survives GC cycles, which matters because chunk buffers are
// megabytes and re-allocating them every GC would dominate allocation cost.
// The list is bounded both by entry count and by total retained bytes.
var outFree struct {
	mu    sync.Mutex
	list  [][]byte
	bytes int
}

// The pool is process-global; limits are sized for a full pipeline working
// set (up to ~16 workers x 4 MiB output x lookahead) so steady-state decoding
// reuses buffers instead of re-allocating them on every GC cycle.
const (
	maxOutFreeEntries = 128
	maxOutFreeBytes   = 512 << 20
)

// getOutBuf returns a zero-length byte buffer with capacity at least n,
// reusing a pooled buffer when available. The returned slice is owned by the
// caller until it is returned with putOutBuf.
func getOutBuf(n int) []byte {
	if n <= 0 {
		return nil
	}
	outFree.mu.Lock()
	var b []byte
	for i := len(outFree.list) - 1; i >= 0; i-- {
		if cap(outFree.list[i]) >= n {
			b = outFree.list[i]
			last := len(outFree.list) - 1
			outFree.list[i] = outFree.list[last]
			outFree.list[last] = nil
			outFree.list = outFree.list[:last]
			outFree.bytes -= cap(b)
			break
		}
	}
	outFree.mu.Unlock()
	if b == nil {
		return make([]byte, 0, n)
	}
	return b[:0]
}

func putOutBuf(b []byte) {
	if cap(b) == 0 || cap(b) > maxPooledOutCap {
		return
	}
	b = b[:0]
	outFree.mu.Lock()
	if len(outFree.list) < maxOutFreeEntries && outFree.bytes+cap(b) <= maxOutFreeBytes {
		outFree.list = append(outFree.list, b)
		outFree.bytes += cap(b)
	}
	outFree.mu.Unlock()
}

// markerSpan describes a patch to apply to chunk output before it is
// returned to the caller. src is the chunk-relative source position: window
// references (src < 0) copy bytes from the preceding 32 KiB window starting at
// index src+maxMatchOffset; output references (src >= 0) copy bytes from an
// earlier range of the same chunk output, with standard LZ overlap doubling.
// Spans are sorted by dst and non-overlapping. Fields are int32 because a
// chunk can hold one span per ~10 output bytes; maxChunkOut bounds offsets.
type markerSpan struct {
	dst, src, length int32
}

// maxChunkOut caps byteWriter output so span offsets fit in int32, leaving
// headroom for the overshoot of one stored block before maxOut is checked.
const maxChunkOut = 1<<31 - 1<<17

func (s markerSpan) win() int { return int(s.src) + maxMatchOffset }

type spanList struct {
	spans []markerSpan
}

// byteWriter is the byte-native parallel chunk output. Literals and matches
// fully internal to the chunk are written directly; matches crossing the
// chunk start or touching placeholder bytes record a markerSpan.
type byteWriter struct {
	out      []byte
	spans    spanList
	maxOut   int
	litCount uint32
}

func (b *byteWriter) literal(c byte) {
	b.out = append(b.out, c)
	b.litCount++
}

// ensureCap grows out to hold at least extra more bytes. The old buffer is
// returned to the output free list so it can be reused by another chunk.
func (b *byteWriter) ensureCap(extra int) {
	if cap(b.out)-len(b.out) >= extra {
		return
	}
	need := len(b.out) + extra
	newCap := cap(b.out) * 2
	if newCap < 64<<10 {
		newCap = 64 << 10
	}
	if newCap < need {
		newCap = need
	}
	nd := getOutBuf(newCap)
	nd = append(nd, b.out...)
	putOutBuf(b.out)
	b.out = nd
}

// overlapsSpans reports whether output bytes from start onward hold
// placeholder or derived bytes, i.e. intersect a span's destination. Spans
// are sorted by dst, non-overlapping and end at or before len(out), so the
// last span decides.
func (b *byteWriter) overlapsSpans(start int) bool {
	sp := b.spans.spans
	if len(sp) == 0 {
		return false
	}
	last := sp[len(sp)-1]
	return int(last.dst+last.length) > start
}

// copyMatch appends length bytes copied from dist bytes back in the output.
// Sources before the chunk start become window spans (placeholder bytes in
// the output); internal sources that touch placeholder bytes record an
// output copy span so patching restores the correct bytes.
func (b *byteWriter) copyMatch(dist, length int) error {
	n := len(b.out)
	if dist <= 0 {
		return fmt.Errorf("%w: invalid match distance %d", ErrCorrupt, dist)
	}
	if dist > maxMatchOffset {
		return fmt.Errorf("%w: match distance %d exceeds window", ErrCorrupt, dist)
	}
	if length == 0 {
		return nil
	}
	if dist > n {
		pre := dist - n
		if pre > length {
			pre = length
		}
		if maxMatchOffset+n-dist < 0 {
			return fmt.Errorf("%w: match reaches before window start", ErrCorrupt)
		}
		b.ensureCap(pre)
		b.out = b.out[:n+pre]
		b.spans.add(markerSpan{dst: int32(n), src: int32(n - dist), length: int32(pre)})
		length -= pre
		if length == 0 {
			return nil
		}
		// The rest copies from chunk output starting at position 0; the
		// destination starts at n+pre == dist, so the distance is unchanged.
		n = len(b.out)
	}
	if length == 0 {
		return nil
	}
	b.ensureCap(length)
	srcStart := n - dist
	if b.overlapsSpans(srcStart) {
		b.spans.add(markerSpan{dst: int32(n), src: int32(srcStart), length: int32(length)})
	}
	base := n
	b.out = b.out[:base+length]
	dst := b.out[base : base+length]
	// Copy the available source prefix, then double to handle overlapping
	// matches (dist < length).
	filled := copy(dst, b.out[srcStart:base])
	for filled < length {
		filled += copy(dst[filled:], dst[:filled])
	}
	return nil
}

// maxOutReached reports whether the output exceeded the configured cap.
func (b *byteWriter) maxOutReached() bool {
	return b.maxOut > 0 && len(b.out) > b.maxOut
}

// add appends a span, merging with the previous span when both destination
// and source continue it (the same LZ copy, split across matches) and both
// read the same side of the chunk start. Spans arrive in increasing dst order.
func (l *spanList) add(s markerSpan) {
	if s.length <= 0 {
		return
	}
	if n := len(l.spans); n > 0 {
		p := &l.spans[n-1]
		if p.dst+p.length == s.dst && p.src+p.length == s.src && (p.src < 0) == (s.src < 0) {
			p.length += s.length
			return
		}
	}
	l.spans = append(l.spans, s)
}

func (l *spanList) reset() {
	l.spans = l.spans[:0]
}

// patch applies the span list to out using the confirmed preceding window
// (chronological order, oldest first, at most 32 KiB). Spans are applied in
// dst order so output copy spans can read already-patched bytes.
func (l *spanList) patch(window, out []byte) error {
	if len(window) > maxMatchOffset {
		window = window[len(window)-maxMatchOffset:]
	}
	validStart := maxMatchOffset - len(window)
	for _, sp := range l.spans {
		d, src, n := int(sp.dst), int(sp.src), int(sp.length)
		if d < 0 || n < 0 || d+n > len(out) {
			return fmt.Errorf("%w: span out of range (dst %d len %d, out %d)", ErrCorrupt, d, n, len(out))
		}
		if src >= 0 {
			if src >= d {
				return fmt.Errorf("%w: invalid copy span src %d dst %d", ErrCorrupt, src, d)
			}
			dst := out[d : d+n]
			filled := copy(dst, out[src:d])
			for filled < n {
				filled += copy(dst[filled:], dst[:filled])
			}
			continue
		}
		win := sp.win()
		if win < 0 || win+n > maxMatchOffset || win < validStart {
			return fmt.Errorf("%w: unresolved marker %d (window %d)", ErrCorrupt, win, len(window))
		}
		from := win - validStart
		copy(out[d:d+n], window[from:from+n])
	}
	return nil
}

// usedWindowIndices returns the sorted unique window indices referenced by
// window spans. It is empty when there are no window spans.
func (l *spanList) usedWindowIndices() []uint16 {
	var used []uint16
	for _, s := range l.spans {
		if s.src >= 0 {
			continue
		}
		for i := 0; i < int(s.length); i++ {
			used = append(used, uint16(s.win()+i))
		}
	}
	if len(used) == 0 {
		return nil
	}
	slices.Sort(used)
	return slices.Compact(used)
}
