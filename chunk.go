package gzip

import (
	"errors"
	"io"
)

// blockMark records a deflate block boundary encountered while decoding a
// speculative chunk. bitPos is the absolute bit position of the boundary and
// out is the number of output symbols decoded before it, relative to the
// chunk start.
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
	markers     *markerBuffer
	marks       []blockMark
	err         error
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

// decodeSegment decodes deflate blocks starting at startBit in marker mode,
// stopping at the first block boundary at or after stopBit, or when a final
// block is reached. maxOut limits the number of decoded symbols (0 disables).
// When recordMarks is set, block boundary positions/offsets are recorded for
// index checkpoint capture.
func decodeSegment(ra io.ReaderAt, size, startBit, stopBit int64, maxOut int, recordMarks bool) *chunk {
	ch := &chunk{startBit: startBit, markers: newMarkerBuffer(64 << 10)}
	{
		var b [1]byte
		if n, err := ra.ReadAt(b[:], startBit>>3); n == 1 && err == nil {
			ch.firstStored = (uint32(b[0])>>uint(startBit&7))&6 == 0
		}
	}
	inf := &inflater{
		br:     newBitReader(ra, size, startBit),
		marker: ch.markers,
		maxOut: maxOut,
	}
	if err := inf.br.init(startBit); err != nil {
		ch.err = err
		return ch
	}
	for {
		if recordMarks {
			ch.marks = append(ch.marks, blockMark{bitPos: inf.br.bitPos, out: len(ch.markers.data)})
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
		if stopBit > 0 && inf.br.bitPos >= stopBit {
			break
		}
	}
	ch.endBit = inf.br.bitPos
	return ch
}
