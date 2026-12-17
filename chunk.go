package gzip

import (
	"errors"
	"io"
	"sync"
)

// blockMark records a deflate block boundary encountered while decoding a
// speculative chunk. bitPos is the absolute bit position of the boundary and
// out is the number of output bytes decoded before it, relative to the chunk
// start.
type blockMark struct {
	bitPos int64
	out    int
}

// chunk is the result of speculatively decoding a segment of a deflate
// stream starting at a candidate block boundary.
type chunk struct {
	startBit    int64 // absolute bit position of first decoded block
	endBit      int64 // absolute bit position of block boundary after last block
	final       bool  // segment ended at a deflate final block
	firstStored bool  // first block is a non-final stored block (btype=0)
	out         []byte
	spans       spanList
	outCRC      uint32 // IEEE CRC32 of out, computed in the worker when patch-free
	crcReady    bool   // outCRC is valid (no spans)
	marks       []blockMark
	err         error
}

var chunkPool = sync.Pool{New: func() any { return new(chunk) }}

func getChunk() *chunk {
	ch := chunkPool.Get().(*chunk)
	ch.reset()
	return ch
}

func (ch *chunk) reset() {
	ch.startBit, ch.endBit = 0, 0
	ch.final, ch.firstStored = false, false
	ch.out = nil
	ch.spans.reset()
	ch.outCRC, ch.crcReady = 0, false
	ch.marks = ch.marks[:0]
	ch.err = nil
}

// releaseChunk returns a chunk to the pool after its output slice ownership
// has been transferred (to the caller or putOutBuf). Span backing storage is
// retained only within a bounded cap.
func releaseChunk(ch *chunk) {
	if ch == nil {
		return
	}
	if cap(ch.spans.spans) > maxPooledSpanCap {
		ch.spans.spans = nil
	}
	ch.out = nil
	ch.spans.reset()
	ch.marks = ch.marks[:0]
	ch.err = nil
	chunkPool.Put(ch)
}

// finalizeOutput computes the chunk CRC in the worker when the output has no
// patches. Chunks with spans defer CRC to resolveChunk after patching.
func (ch *chunk) finalizeOutput() {
	if ch.err != nil {
		return
	}
	if len(ch.spans.spans) == 0 {
		ch.outCRC = crc32Of(ch.out)
		ch.crcReady = true
	}
}

// MarkMode controls whether block-boundary marks are recorded during chunk
// decoding and for what purpose.
type MarkMode uint8

const (
	// MarksNone records no block marks.
	MarksNone MarkMode = iota
	// MarksIndex records marks for index checkpoint capture.
	MarksIndex
	// MarksLive records marks for live checkpoint callbacks.
	MarksLive
)

// decodeScratch holds per-worker buffers reused across speculative chunks.
type decodeScratch struct {
	bitBuf  []byte
	marks   []blockMark
	findBuf []byte
	taint   []outRange
	outHint int // initial output buffer capacity hint for the next chunk
}

// boundedReaderAt restricts reads to offsets below end.
type boundedReaderAt struct {
	ra  io.ReaderAt
	end int64
}

func (b boundedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if off >= b.end {
		return 0, io.EOF
	}
	if int64(len(p)) > b.end-off {
		p = p[:b.end-off]
	}
	n, err := b.ra.ReadAt(p, off)
	if n == 0 && err == nil {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

// decodeSegment decodes a deflate segment into bytes, stopping at the first
// block boundary at or after stopBit, or when a final block is reached.
// maxOut limits the number of decoded bytes (0 disables). When markMode is
// not MarksNone, block boundary positions/offsets are recorded.
func decodeSegment(ra io.ReaderAt, size, startBit, stopBit int64, maxOut int, markMode MarkMode) *chunk {
	return decodeSegmentScratch(ra, size, startBit, stopBit, 0, maxOut, markMode, nil)
}

// decodeSegmentScratch is decodeSegment with reusable per-worker scratch
// buffers (may be nil).
func decodeSegmentScratch(ra io.ReaderAt, size, startBit, stopBit int64, targetOut, maxOut int, markMode MarkMode, sc *decodeScratch) *chunk {
	ch := getChunk()
	ch.startBit = startBit
	var marks []blockMark
	var bitBuf []byte
	var taint []outRange
	if sc != nil {
		marks = sc.marks[:0]
		bitBuf = sc.bitBuf
		taint = sc.taint[:0]
	}
	{
		var b [1]byte
		if n, err := ra.ReadAt(b[:], startBit>>3); n == 1 && err == nil {
			ch.firstStored = (uint32(b[0])>>uint(startBit&7))&6 == 0
		}
	}
	hint := 64 << 10
	if sc != nil && sc.outHint > hint {
		hint = sc.outHint
	}
	// Text-like data taints nearly every match, so a chunk can hold hundreds
	// of thousands of spans: reuse span and taint storage across chunks.
	bw := &byteWriter{out: getOutBuf(hint)[:0], spans: ch.spans, taint: taint, maxOut: maxOut}
	defer func() {
		ch.out = bw.out
		ch.spans = bw.spans
		if sc != nil && cap(bw.taint) <= maxPooledTaintCap {
			sc.taint = bw.taint
		}
	}()
	br := newBitReaderBuf(ra, size, startBit, bitBuf)
	inf := &inflater{
		br: br,
		bw: bw,
	}
	if err := inf.br.init(startBit); err != nil {
		ch.err = err
		ch.out = nil
		return ch
	}
	for {
		if markMode != MarksNone {
			marks = append(marks, blockMark{bitPos: inf.br.bitPos, out: len(bw.out)})
		}
		if err := inf.nextBlock(); err != nil {
			if errors.Is(err, io.EOF) {
				ch.final = true
				break
			}
			ch.err = err
			return ch
		}
		if inf.final {
			ch.final = true
			break
		}
		if targetOut > 0 && len(bw.out) >= targetOut {
			break
		}
		if stopBit > 0 && inf.br.bitPos >= stopBit {
			break
		}
	}
	if maxOut > 0 && len(bw.out) > maxOut {
		ch.err = ErrTooLarge
		return ch
	}
	ch.endBit = inf.br.bitPos
	// Copy marks into the chunk's own storage: sc.marks is reused by the next
	// task on this worker while this chunk may not be resolved yet.
	ch.marks = append(ch.marks[:0], marks...)
	if sc != nil {
		sc.marks = marks
		if cap(br.buf) > 0 {
			sc.bitBuf = br.buf
		}
	}
	return ch
}
