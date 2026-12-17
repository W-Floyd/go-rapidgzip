package gzip

import (
	"math"
	"sync"
	"sync/atomic"
	"unsafe"
)

// freeList is a LIFO free list of slices. Unlike sync.Pool it survives GC
// cycles, which matters because chunk buffers are megabytes and re-allocating
// them every GC would dominate allocation cost.
//
// It sizes itself: it never retains more elements than were out (handed out
// by get and not yet put back) at once, since a pool larger than the peak
// working set is never reused. The shared poolBudget caps all lists together.
type freeList[T any] struct {
	mu         sync.Mutex
	list       [][]T
	elems      int // retained elements
	out        int // elements handed out and not yet put back
	peak       int // high-water mark of out
	maxEntries int
	maxCap     int // largest entry worth keeping
}

// poolBudget is the byte cap shared by all free lists.
type poolBudget struct {
	retained atomic.Int64
	limit    atomic.Int64
}

func (b *poolBudget) reserve(n int64) bool {
	for {
		r := b.retained.Load()
		if r+n > b.limit.Load() {
			return false
		}
		if b.retained.CompareAndSwap(r, r+n) {
			return true
		}
	}
}

const (
	maxOutFreeEntries  = 128
	maxSpanFreeEntries = 128
	maxPooledOutCap    = 64 << 20
	maxPooledSpanCap   = 16 << 20 // spans
	minSpanCap         = 4096
)

var (
	budget   = newPoolBudget()
	outFree  = freeList[byte]{maxEntries: maxOutFreeEntries, maxCap: maxPooledOutCap}
	spanFree = freeList[markerSpan]{maxEntries: maxSpanFreeEntries, maxCap: maxPooledSpanCap}
)

func newPoolBudget() *poolBudget {
	b := new(poolBudget)
	b.limit.Store(math.MaxInt64)
	return b
}

func elemSize[T any]() int64 { var z T; return int64(unsafe.Sizeof(z)) }

// get returns a zero-length slice with capacity at least n, reusing a pooled
// one when available. The caller owns it until it is returned with put.
func (f *freeList[T]) get(n int) []T {
	if n <= 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// Best fit: handing a large buffer to a small request leaves the next
	// large request to allocate.
	best := -1
	for i := range f.list {
		if c := cap(f.list[i]); c >= n && (best < 0 || c < cap(f.list[best])) {
			best = i
		}
	}
	var b []T
	if best >= 0 {
		b = f.list[best]
		f.remove(best)
	}
	if b == nil {
		b = make([]T, 0, n)
	}
	f.out += cap(b)
	f.peak = max(f.peak, f.out)
	return b[:0]
}

func (f *freeList[T]) put(b []T) {
	c := cap(b)
	if c == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.out = max(f.out-c, 0)
	if c > f.maxCap || c > f.peak {
		return
	}
	// Over a bound, evict smaller entries first: a request a small buffer
	// cannot serve allocates anew, so larger buffers are the reusable ones.
	for len(f.list) >= f.maxEntries || f.elems+c > f.peak {
		i := f.smallest()
		if cap(f.list[i]) >= c {
			return
		}
		f.remove(i)
	}
	if !budget.reserve(int64(c) * elemSize[T]()) {
		return
	}
	f.list = append(f.list, b[:0])
	f.elems += c
}

func (f *freeList[T]) smallest() int {
	m := 0
	for i := range f.list {
		if cap(f.list[i]) < cap(f.list[m]) {
			m = i
		}
	}
	return m
}

// remove drops entry i, releasing its share of the budget.
func (f *freeList[T]) remove(i int) {
	c := cap(f.list[i])
	last := len(f.list) - 1
	f.list[i] = f.list[last]
	f.list[last] = nil
	f.list = f.list[:last]
	f.elems -= c
	budget.retained.Add(-int64(c) * elemSize[T]())
}

// trim drops entries, newest first, until the shared budget is within limit
// or the list is empty. resetPeak restarts the high-water mark from the
// elements currently out.
func (f *freeList[T]) trim(limit int64, resetPeak bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for len(f.list) > 0 && budget.retained.Load() > limit {
		f.remove(len(f.list) - 1)
	}
	if resetPeak {
		f.peak = f.out
	}
}

var poolLimitMu sync.Mutex

// SetBufferPoolLimit caps the bytes of decode buffers that parallel decoding
// keeps between Readers, shared by every Reader in the process, and returns
// the previous cap. It takes effect immediately, dropping pooled buffers over
// the new cap; 0 disables pooling and a negative n removes the cap.
//
// Without a cap the pools keep at most the buffers that were in use at once
// at the busiest point since the last ReleaseBuffers, so they track the
// process's actual peak working set.
func SetBufferPoolLimit(n int64) (prev int64) {
	if n < 0 {
		n = math.MaxInt64
	}
	poolLimitMu.Lock()
	defer poolLimitMu.Unlock()
	prev = budget.limit.Swap(n)
	outFree.trim(n, false)
	spanFree.trim(n, false)
	if prev == math.MaxInt64 {
		prev = -1
	}
	return prev
}

// ReleaseBuffers drops every pooled decode buffer so the garbage collector
// can reclaim them, and restarts peak tracking from the buffers in use now,
// so a process that has finished a large batch drops back to what it uses
// next. Open Readers keep working. The cap set by SetBufferPoolLimit stays.
func ReleaseBuffers() {
	outFree.trim(-1, true)
	spanFree.trim(-1, true)
}

func getOutBuf(n int) []byte { return outFree.get(n) }
func putOutBuf(b []byte)     { outFree.put(b) }
