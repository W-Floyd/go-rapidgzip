package gzip

import (
	"fmt"
	"slices"
	"sort"
	"sync"
)

const (
	// markerBase is the size of the 32 KiB preceding-window coordinate space.
	// A window index win addresses byte win of the left-aligned 32 KiB window
	// preceding a chunk: relative to chunk output position n, a source at
	// absolute chunk-relative position p = n-dist maps to win = 32768 + p.
	markerBase = maxMatchOffset // 32768

	maxPooledOutCap   = 8 << 20 // bytes
	maxPooledSpanCap  = 1 << 18 // spans
	maxPooledTaintCap = 1 << 18 // ranges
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
// returned to the caller. Window references (src < 0) copy bytes from the
// preceding 32 KiB window starting at index win. Output references (src >= 0)
// copy bytes from an earlier range of the same chunk output, with standard
// LZ overlap doubling. Spans are sorted by dst and non-overlapping.
type markerSpan struct {
	dst    int
	win    int // window index when src < 0
	src    int // chunk output offset when src >= 0; -1 for window spans
	length int
}

type spanList struct {
	spans []markerSpan
}

// outRange is a half-open [start, end) range of chunk output bytes that
// contain placeholders and therefore require patching (or derived bytes that
// must be re-copied from patched data).
type outRange struct {
	start int
	end   int
}

// byteWriter is the byte-native parallel chunk output. Literals and matches
// fully internal to the chunk are written directly; matches crossing the
// chunk start or touching placeholder bytes record a markerSpan.
type byteWriter struct {
	out      []byte
	spans    spanList
	taint    []outRange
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

func (b *byteWriter) addSpan(s markerSpan) {
	b.spans.add(s)
	b.taint = appendRange(b.taint, outRange{s.dst, s.dst + s.length})
}

// appendRange inserts [start, end) into sorted, merged ranges. New ranges are
// always to the right of existing ones during decode, but handle general
// insertion for safety.
func appendRange(rs []outRange, r outRange) []outRange {
	if r.start >= r.end {
		return rs
	}
	if len(rs) == 0 || r.start >= rs[len(rs)-1].end {
		if len(rs) > 0 && r.start <= rs[len(rs)-1].end {
			rs[len(rs)-1].end = r.end
			return rs
		}
		return append(rs, r)
	}
	i := 0
	for i < len(rs) && rs[i].end < r.start {
		i++
	}
	if i == len(rs) {
		return append(rs, r)
	}
	if r.start > rs[i].start {
		r.start = rs[i].start
	}
	if r.end < rs[i].end {
		r.end = rs[i].end
	}
	j := i + 1
	for j < len(rs) && rs[j].start <= r.end {
		if rs[j].end > r.end {
			r.end = rs[j].end
		}
		j++
	}
	rs[i] = r
	copy(rs[i+1:], rs[j:])
	return rs[:len(rs)-(j-i-1)]
}

// overlapsTaint reports whether [start, end) intersects any taint range.
// The ranges are sorted and non-overlapping, so binary search is safe and
// keeps the check O(log n) when a chunk accumulates many taint ranges.
func (b *byteWriter) overlapsTaint(start, end int) bool {
	if start >= end || len(b.taint) == 0 {
		return false
	}
	// Match sources sit just behind the write position, so the last range
	// usually decides.
	last := b.taint[len(b.taint)-1]
	if last.end <= start {
		return false
	}
	if last.start < end {
		return true
	}
	i := sort.Search(len(b.taint), func(i int) bool { return b.taint[i].end > start })
	return i < len(b.taint) && b.taint[i].start < end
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
		first := maxMatchOffset + n - dist
		if first < 0 {
			return fmt.Errorf("%w: match reaches before window start", ErrCorrupt)
		}
		b.ensureCap(pre)
		b.out = b.out[:n+pre]
		b.addSpan(markerSpan{dst: n, win: first, src: -1, length: pre})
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
	if b.overlapsTaint(srcStart, n) {
		b.addSpan(markerSpan{dst: n, src: srcStart, length: length})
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

// add appends a span, merging with the previous span when adjacent and
// consistent. Spans arrive in increasing dst order.
func (l *spanList) add(s markerSpan) {
	if s.length <= 0 {
		return
	}
	if n := len(l.spans); n > 0 {
		p := &l.spans[n-1]
		if p.dst+p.length == s.dst && p.src == s.src {
			if p.src >= 0 {
				if p.src+p.length == s.src {
					p.length += s.length
					return
				}
			} else if p.win+p.length == s.win {
				p.length += s.length
				return
			}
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
	for _, s := range l.spans {
		if s.dst < 0 || s.length < 0 || s.dst+s.length > len(out) {
			return fmt.Errorf("%w: span out of range (dst %d len %d, out %d)", ErrCorrupt, s.dst, s.length, len(out))
		}
		if s.src >= 0 {
			if s.src < 0 || s.src >= s.dst {
				return fmt.Errorf("%w: invalid copy span src %d dst %d", ErrCorrupt, s.src, s.dst)
			}
			dst := out[s.dst : s.dst+s.length]
			filled := copy(dst, out[s.src:s.dst])
			for filled < s.length {
				filled += copy(dst[filled:], dst[:filled])
			}
			continue
		}
		if s.win < 0 || s.win+s.length > maxMatchOffset || s.win < validStart {
			return fmt.Errorf("%w: unresolved marker %d (window %d)", ErrCorrupt, s.win, len(window))
		}
		from := s.win - validStart
		copy(out[s.dst:s.dst+s.length], window[from:from+s.length])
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
		for i := 0; i < s.length; i++ {
			used = append(used, uint16(s.win+i))
		}
	}
	if len(used) == 0 {
		return nil
	}
	slices.Sort(used)
	return slices.Compact(used)
}
