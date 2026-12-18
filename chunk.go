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

	// WithLiveBlocks: the blocks decoded, their tokens and their dynamic
	// headers' bits.
	recs []blockRec
	toks []Token
	hdrs []byte
}

// blockRec is a block decodeSegmentScratch recorded: its fields as Block
// has them, its tokens toks[tok0:tok1], a dynamic header's bits
// hdrs[hdr0:] (hdrBits of them), and its plain text from output offset out.
type blockRec struct {
	start, end   int64
	final        bool
	typ          uint8
	pad, padBits uint8
	len          uint16
	hdrBits      int
	out          int
	tok0, tok1   int
	hdr0         int
}

var tokPool = sync.Pool{New: func() any { return []Token(nil) }}

func putToks(t []Token) {
	if cap(t) > 0 && cap(t) <= 1<<20 { // a pathological chunk's need not stay
		tokPool.Put(t[:0])
	}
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
	ch.recs, ch.hdrs = ch.recs[:0], ch.hdrs[:0]
	putToks(ch.toks)
	ch.toks = nil
}

// releaseChunk returns a chunk to the pool after its output slice ownership
// has been transferred (to the caller or putOutBuf). Span storage goes back
// to its free list.
func releaseChunk(ch *chunk) {
	if ch == nil {
		return
	}
	ch.out = nil
	ch.spans.release()
	ch.marks = ch.marks[:0]
	ch.err = nil
	ch.recs, ch.hdrs = ch.recs[:0], ch.hdrs[:0]
	putToks(ch.toks)
	ch.toks = nil
	chunkPool.Put(ch)
}

// discardChunk releases a chunk whose output nobody will read.
func discardChunk(ch *chunk) {
	if ch == nil {
		return
	}
	putOutBuf(ch.out)
	releaseChunk(ch)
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

// markMode controls whether block-boundary marks are recorded during chunk
// decoding and for what purpose.
type markMode uint8

const (
	// marksNone records no block marks.
	marksNone markMode = iota
	// marksIndex records marks for index checkpoint capture.
	marksIndex
	// marksLive records marks for live checkpoint callbacks.
	marksLive
)

// decodeScratch holds per-worker buffers reused across speculative chunks.
type decodeScratch struct {
	bitBuf  []byte
	marks   []blockMark
	findBuf []byte
	outHint int // initial output buffer capacity hint for the next chunk
	inf     *inflater

	unchecked bool // decode with WithUnsafeDecode's loops
	rec       bool // record blocks and tokens, for WithLiveBlocks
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
// maxOut limits the number of decoded bytes (0 means maxChunkOut). When mode is
// not marksNone, block boundary positions/offsets are recorded.
func decodeSegment(ra io.ReaderAt, size, startBit, stopBit int64, maxOut int, mode markMode) *chunk {
	return decodeSegmentScratch(ra, size, startBit, stopBit, 0, maxOut, mode, nil)
}

// decodeSegmentScratch is decodeSegment with reusable per-worker scratch
// buffers (may be nil).
func decodeSegmentScratch(ra io.ReaderAt, size, startBit, stopBit int64, targetOut, maxOut int, mode markMode, sc *decodeScratch) *chunk {
	ch := getChunk()
	ch.startBit = startBit
	var marks []blockMark
	var bitBuf []byte
	if sc != nil {
		marks = sc.marks[:0]
		bitBuf = sc.bitBuf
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
	if maxOut <= 0 || maxOut > maxChunkOut {
		maxOut = maxChunkOut
	}
	bw := &byteWriter{out: getOutBuf(hint)[:0], spans: ch.spans, maxOut: maxOut}
	rec := sc != nil && sc.rec
	defer func() {
		ch.out = bw.out
		ch.spans = bw.spans
	}()
	br := newBitReaderBuf(ra, size, startBit, bitBuf)
	// The inflater is ~19 KB of tables: reuse the scratch's, which matters
	// for streams of many tiny members, one chunk each.
	var inf *inflater
	if sc != nil {
		if sc.inf == nil {
			sc.inf = &inflater{}
		}
		inf = sc.inf
		defer func() { inf.br, inf.bw = nil, nil }()
	} else {
		inf = &inflater{}
	}
	inf.reset(br)
	inf.bw, inf.unchecked = bw, sc != nil && sc.unchecked
	if rec {
		inf.rec, inf.toks = true, tokPool.Get().([]Token)[:0]
		defer func() { ch.toks, inf.toks = inf.toks, nil }()
	}
	if err := inf.br.init(startBit); err != nil {
		ch.err = err
		ch.out = nil
		return ch
	}
	for {
		if mode != marksNone {
			marks = append(marks, blockMark{bitPos: inf.br.bitPos, out: len(bw.out)})
		}
		var err error
		if rec {
			var r blockRec
			if ch.hdrs, err = inf.nextBlockRec(&r, ch.hdrs); err == nil {
				ch.recs = append(ch.recs, r)
			}
		} else {
			err = inf.nextBlock()
		}
		if err != nil {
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
