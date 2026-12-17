package gzip

import (
	"errors"
	"io"
	"sort"
	"sync"
)

// errStreamGap is returned when a reader requests bytes that have already
// been discarded from the bounded read-ahead buffer.
var errStreamGap = errors.New("gzip: read-ahead buffer gap")

type raBlock struct {
	start int64
	data  []byte
}

// readAheadBuffer adapts a non-seekable io.Reader into an io.ReaderAt backed
// by a bounded, on-demand buffer. A single producer goroutine reads
// sequentially from r; consumers request absolute byte ranges via readAt and
// block until the producer has filled them (or the stream ends). Blocks fully
// behind consumedBase are discarded to bound memory use.
type readAheadBuffer struct {
	r         io.Reader
	blockSize int
	maxBytes  int64

	mu           sync.Mutex
	cond         *sync.Cond
	blocks       []raBlock
	produced     int64 // bytes read from r so far (offset of next byte)
	consumedBase int64 // blocks ending at or before this offset are discarded
	want         int64 // producer keeps reading until produced >= want
	eof          bool
	readErr      error
	closed       bool
	done         chan struct{}
}

// newReadAheadBuffer starts a read-ahead buffer over r. blockSize is the
// allocation granularity, maxBlocks bounds buffered data to
// blockSize*maxBlocks bytes.
func newReadAheadBuffer(r io.Reader, blockSize int, maxBlocks int) *readAheadBuffer {
	if blockSize < 4096 {
		blockSize = 4096
	}
	if maxBlocks < 4 {
		maxBlocks = 4
	}
	b := &readAheadBuffer{
		r:         r,
		blockSize: blockSize,
		maxBytes:  int64(blockSize) * int64(maxBlocks),
		done:      make(chan struct{}),
	}
	b.cond = sync.NewCond(&b.mu)
	go b.producer()
	return b
}

func (b *readAheadBuffer) producer() {
	defer close(b.done)
	buf := make([]byte, b.blockSize)
	for {
		b.mu.Lock()
		for !b.closed && !b.eof && b.readErr == nil && b.produced >= b.want {
			b.cond.Wait()
		}
		if b.closed || b.eof || b.readErr != nil {
			b.mu.Unlock()
			return
		}
		off := b.produced
		b.mu.Unlock()

		n, err := b.r.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])
			b.mu.Lock()
			b.blocks = append(b.blocks, raBlock{start: off, data: data})
			b.produced += int64(n)
			if err != nil {
				if errors.Is(err, io.EOF) {
					b.eof = true
				} else {
					b.readErr = err
				}
			}
			b.cond.Broadcast()
			b.mu.Unlock()
			if err != nil {
				return
			}
			continue
		}
		if err != nil {
			b.mu.Lock()
			if errors.Is(err, io.EOF) {
				b.eof = true
			} else {
				b.readErr = err
			}
			b.cond.Broadcast()
			b.mu.Unlock()
			return
		}
	}
}

// copyFromBlocks copies bytes starting at off from buffered blocks into p.
func (b *readAheadBuffer) copyFromBlocks(p []byte, off int64) int {
	if len(b.blocks) == 0 {
		return 0
	}
	idx := sort.Search(len(b.blocks), func(i int) bool {
		return b.blocks[i].start+int64(len(b.blocks[i].data)) > off
	})
	copied := 0
	for idx < len(b.blocks) && copied < len(p) {
		blk := b.blocks[idx]
		if blk.start > off+int64(copied) {
			break // gap (should not happen)
		}
		rel := off + int64(copied) - blk.start
		if rel < 0 {
			rel = 0
		}
		if rel >= int64(len(blk.data)) {
			idx++
			continue
		}
		n := copy(p[copied:], blk.data[rel:])
		copied += n
		idx++
	}
	return copied
}

// readAt implements io.ReaderAt over the bounded buffer. It blocks until the
// requested range is available or the stream ends.
func (b *readAheadBuffer) readAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("gzip: negative offset")
	}
	if len(p) == 0 {
		return 0, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for {
		if b.closed {
			return 0, io.ErrClosedPipe
		}
		if off < b.consumedBase {
			return 0, errStreamGap
		}
		n := b.copyFromBlocks(p, off)
		if n == len(p) {
			return n, nil
		}
		if b.readErr != nil {
			if n > 0 {
				return n, b.readErr
			}
			return 0, b.readErr
		}
		if b.eof && off+int64(n) >= b.produced {
			if n > 0 {
				return n, io.EOF
			}
			return 0, io.EOF
		}
		target := off + int64(len(p))
		if target > b.want {
			b.want = target
			b.cond.Broadcast()
		}
		b.cond.Wait()
	}
}

func (b *readAheadBuffer) discardLocked(off int64) {
	if off <= b.consumedBase {
		return
	}
	b.consumedBase = off
	i := 0
	for i < len(b.blocks) && b.blocks[i].start+int64(len(b.blocks[i].data)) <= off {
		i++
	}
	if i > 0 {
		b.blocks = append(b.blocks[:0], b.blocks[i:]...)
	}
	b.cond.Broadcast()
}

// discardBefore drops buffered blocks that end at or before off.
func (b *readAheadBuffer) discardBefore(off int64) {
	b.mu.Lock()
	b.discardLocked(off)
	b.mu.Unlock()
}

// close stops the producer and releases buffered blocks.
func (b *readAheadBuffer) close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.blocks = nil
	b.cond.Broadcast()
	b.mu.Unlock()
	<-b.done
	return nil
}

// ReadAt implements io.ReaderAt for readAheadBuffer.
func (b *readAheadBuffer) ReadAt(p []byte, off int64) (int, error) {
	return b.readAt(p, off)
}

// streamDecoder adapts parDecoder to a non-seekable input by backing it with
// a bounded readAheadBuffer (an io.ReaderAt of unknown length).
type streamDecoder struct {
	dec *parDecoder
	buf *readAheadBuffer
}

// newStreamDecoder starts parallel speculative decoding over a non-seekable
// stream. The stream size is unknown (-1); tasks block in ReadAt until the
// producer has read the needed compressed bytes.
func newStreamDecoder(r io.Reader, opts options, ix *Index) (*streamDecoder, Header, error) {
	defOpts := defaultOptions()
	if opts.Workers <= 0 {
		opts.Workers = defOpts.Workers
	}
	if opts.ChunkSize <= 0 {
		// Stream mode keeps a fixed 1 MiB target; auto-tuning is only for
		// the seekable parallel path.
		opts.ChunkSize = 1 << 20
	}
	blockSize := opts.ChunkSize
	if blockSize < 32<<10 {
		blockSize = 32 << 10
	}
	workers := opts.Workers
	readAhead := opts.ReadAhead
	if readAhead <= 0 {
		readAhead = max(2*workers, 2)
	}
	maxBlocks := 2 * (workers + readAhead + 4)
	buf := newReadAheadBuffer(r, blockSize, maxBlocks)
	dec, hdr, err := newParDecoder(buf, 0, -1, opts, ix)
	if err != nil {
		_ = buf.close()
		return nil, Header{}, err
	}
	return &streamDecoder{dec: dec, buf: buf}, hdr, nil
}

// newStreamParallelReader returns a parallelReader over a non-seekable r.
func newStreamParallelReader(r io.Reader, opts options, ix *Index) (*parallelReader, error) {
	sd, hdr, err := newStreamDecoder(r, opts, ix)
	if err != nil {
		return nil, err
	}
	return &parallelReader{dec: sd.dec, hdr: hdr, stream: sd}, nil
}

func (s *streamDecoder) next() ([]byte, error) {
	out, err := s.dec.next()
	if out != nil || err != nil {
		if s.dec.curGrid > 0 {
			safe := s.dec.gridBit(s.dec.curGrid) / 8
			if safe > 1<<20 {
				s.buf.discardBefore(safe - 1<<20)
			}
		}
	}
	return out, err
}

func (s *streamDecoder) stop() {
	if s.dec != nil {
		s.dec.stop()
	}
	if s.buf != nil {
		_ = s.buf.close()
	}
}
