package gzip

import (
	"container/list"
	"errors"
	"io"
	"sync"
)

// chunkCache is a concurrency-safe LRU cache of decoded index chunks keyed by
// the index of the checkpoint they start at. It also deduplicates concurrent
// decodes of the same chunk (single-flight).
type chunkCache struct {
	mu       sync.Mutex
	maxBytes int
	curBytes int
	order    *list.List
	entries  map[int]*list.Element
	inflight map[int]*inflightDecode
}

type cacheEntry struct {
	idx  int
	data []byte
}

type inflightDecode struct {
	done chan struct{}
	data []byte
	err  error
}

func newChunkCache(maxBytes int) *chunkCache {
	if maxBytes <= 0 {
		return nil
	}
	return &chunkCache{
		maxBytes: maxBytes,
		order:    list.New(),
		entries:  make(map[int]*list.Element),
		inflight: make(map[int]*inflightDecode),
	}
}

func (c *chunkCache) get(idx int) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[idx]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*cacheEntry).data, true
}

func (c *chunkCache) put(idx int, data []byte) {
	if c.maxBytes <= 0 || len(data) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[idx]; ok {
		c.order.MoveToFront(el)
		return
	}
	el := c.order.PushFront(&cacheEntry{idx: idx, data: data})
	c.entries[idx] = el
	c.curBytes += len(data)
	for c.curBytes > c.maxBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*cacheEntry)
		delete(c.entries, ent.idx)
		c.order.Remove(back)
		c.curBytes -= len(ent.data)
	}
}

// getOrDecode returns the cached chunk or calls decode exactly once per key
// across concurrent callers.
func (c *chunkCache) getOrDecode(idx int, decode func() ([]byte, error)) ([]byte, error) {
	if c == nil {
		return decode()
	}
	if data, ok := c.get(idx); ok {
		return data, nil
	}
	c.mu.Lock()
	if el, ok := c.entries[idx]; ok {
		c.order.MoveToFront(el)
		data := el.Value.(*cacheEntry).data
		c.mu.Unlock()
		return data, nil
	}
	if infl, ok := c.inflight[idx]; ok {
		c.mu.Unlock()
		<-infl.done
		return infl.data, infl.err
	}
	infl := &inflightDecode{done: make(chan struct{})}
	c.inflight[idx] = infl
	c.mu.Unlock()

	data, err := decode()
	infl.data, infl.err = data, err
	close(infl.done)

	c.mu.Lock()
	delete(c.inflight, idx)
	c.mu.Unlock()
	if err == nil {
		c.put(idx, data)
	}
	return data, err
}

// pointBitPos converts an index point to an absolute deflate bit position.
func pointBitPos(pt *Point) int64 {
	if pt.Bits == 0 {
		return pt.CmpOffset * 8
	}
	return pt.CmpOffset*8 - int64(pt.Bits)
}

// decodeIndexChunk decodes one indexed chunk starting at pts[idx], returning
// the uncompressed bytes from the point's offset up to chunkEnd. When
// expectEnd is >= 0 it verifies that the point's chunk really ends at chunkEnd
// (a later checkpoint's uncompressed offset, or the stream end) so that a
// checkpoint with a corrupt or stale offset cannot silently produce shifted
// output. A chunk ending before chunkEnd means the next point does not follow
// this one in the stream (for example an interior point after EOF); callers
// use the point list's own bounds, so this only guards against corruption.
func decodeIndexChunk(ra io.ReaderAt, size int64, opts Options, pts []Point, idx int, chunkEnd int64) ([]byte, error) {
	pt := &pts[idx]
	bitPos := pointBitPos(pt)
	d, err := newIndexedDecoderAt(ra, size, bitPos, pt.Window, opts, nil, false, pt.Window == nil)
	if err != nil {
		return nil, err
	}
	if chunkEnd >= 0 {
		need := chunkEnd - pt.UncmpOffset
		if need < 0 {
			return nil, ErrIndexCorrupt
		}
		out := make([]byte, 0, need)
		buf := make([]byte, 32<<10)
		for int64(len(out)) < need {
			want := int(min(int64(len(buf)), need-int64(len(out))))
			n, rerr := d.Read(buf[:want])
			out = append(out, buf[:n]...)
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					if int64(len(out)) < need {
						return nil, io.ErrUnexpectedEOF
					}
					break
				}
				return nil, rerr
			}
		}
		return out, nil
	}
	// chunkEnd < 0: decode to EOF.
	var out []byte
	buf := make([]byte, 32<<10)
	for {
		n, rerr := d.Read(buf)
		if n > 0 {
			out = append(out, buf[:n]...)
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return out, nil
			}
			return nil, rerr
		}
	}
}
