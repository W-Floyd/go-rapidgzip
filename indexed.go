package gzip

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"
)

// readFullAt is ra.ReadAt that treats a short read as io.ErrUnexpectedEOF and
// passes other source errors through.
func readFullAt(ra io.ReaderAt, b []byte, off int64) error {
	n, err := ra.ReadAt(b, off)
	if n == len(b) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// parseMemberHeader parses the gzip member header beginning at off, returning
// the parsed Header, the byte offset of the first deflate byte, and the offset
// of the next member's header start (after the trailer, which is not read
// here). It returns io.EOF when off == size and io.ErrUnexpectedEOF on a
// truncated header.
func parseMemberHeader(ra io.ReaderAt, size int64, off int64) (Header, int64, error) {
	var hdr Header
	if size >= 0 && off == size {
		return hdr, off, io.EOF
	}
	if size >= 0 && off > size {
		return hdr, off, io.ErrUnexpectedEOF
	}
	var buf [10]byte
	if n, err := ra.ReadAt(buf[:], off); n < 10 {
		if err != nil && !errors.Is(err, io.EOF) {
			return hdr, off, err
		}
		if n == 0 {
			return hdr, off, io.EOF
		}
		return hdr, off, io.ErrUnexpectedEOF
	}
	if buf[0] != gzipID1 || buf[1] != gzipID2 || buf[2] != gzipDeflate {
		return hdr, off, ErrHeader
	}
	// Reserved FLG bits are ignored, as compress/gzip does.
	flg := buf[3]
	if t := int64(le.Uint32(buf[4:8])); t > 0 {
		hdr.ModTime = time.Unix(t, 0)
	}
	hdr.OS = buf[9]
	pos := off + 10
	digest := crc32.ChecksumIEEE(buf[:10])
	readExact := func(n int) ([]byte, error) {
		if n < 0 || (size >= 0 && pos+int64(n) > size) {
			return nil, io.ErrUnexpectedEOF
		}
		b := make([]byte, n)
		if err := readFullAt(ra, b, pos); err != nil {
			return nil, err
		}
		pos += int64(n)
		digest = crc32.Update(digest, crc32.IEEETable, b)
		return b, nil
	}
	readString := func() (string, error) {
		var out []byte
		for {
			var b [1]byte
			if size >= 0 && pos >= size {
				return "", io.ErrUnexpectedEOF
			}
			if err := readFullAt(ra, b[:], pos); err != nil {
				return "", err
			}
			pos++
			digest = crc32.Update(digest, crc32.IEEETable, b[:])
			if b[0] == 0 {
				break
			}
			out = append(out, b[0])
			if len(out) > 512 {
				return "", ErrHeader
			}
		}
		// Latin-1 to UTF-8 conversion matching compress/gzip.
		needConv := false
		for _, c := range out {
			if c > 0x7f {
				needConv = true
				break
			}
		}
		if !needConv {
			return string(out), nil
		}
		r := make([]rune, 0, len(out))
		for _, c := range out {
			r = append(r, rune(c))
		}
		return string(r), nil
	}
	if flg&flagExtra != 0 {
		lb, err := readExact(2)
		if err != nil {
			return hdr, off, err
		}
		data, err := readExact(int(le.Uint16(lb)))
		if err != nil {
			return hdr, off, err
		}
		hdr.Extra = data
	}
	if flg&flagName != 0 {
		s, err := readString()
		if err != nil {
			return hdr, off, err
		}
		hdr.Name = s
	}
	if flg&flagComment != 0 {
		s, err := readString()
		if err != nil {
			return hdr, off, err
		}
		hdr.Comment = s
	}
	if flg&flagHdrCrc != 0 {
		var b [2]byte
		if size >= 0 && pos+2 > size {
			return hdr, off, io.ErrUnexpectedEOF
		}
		if err := readFullAt(ra, b[:], pos); err != nil {
			return hdr, off, err
		}
		pos += 2
		if le.Uint16(b[:]) != uint16(digest) {
			return hdr, off, ErrHeader
		}
	}
	return hdr, pos, nil
}

// endMember checks the trailer of the gzip member whose final deflate block
// ends at endBit, then finds the next member when multistream is set. It
// returns the next member's deflate start bit, or -1 at end of stream, and
// the bit just past the trailer. verify compares the trailer against crc and
// isize.
func endMember(ra io.ReaderAt, size, endBit int64, verify bool, crc, isize uint32, multistream bool) (next, trailerEnd int64, err error) {
	footerOff := (endBit + 7) / 8
	if err := readTrailer(ra, size, footerOff, verify, crc, isize); err != nil {
		return 0, 0, err
	}
	trailerEnd = (footerOff + 8) * 8
	if !multistream {
		return -1, trailerEnd, nil
	}
	_, deflateOff, err := parseMemberHeader(ra, size, footerOff+8)
	if errors.Is(err, io.EOF) {
		return -1, trailerEnd, nil
	}
	if err != nil {
		return 0, 0, err
	}
	return deflateOff * 8, trailerEnd, nil
}

// readTrailer reads the 8-byte gzip trailer at off and, when verify is set,
// checks it against crc and isize.
func readTrailer(ra io.ReaderAt, size, off int64, verify bool, crc, isize uint32) error {
	if size >= 0 && off+8 > size {
		return io.ErrUnexpectedEOF
	}
	var foot [8]byte
	if err := readFullAt(ra, foot[:], off); err != nil {
		return err
	}
	if verify && (le.Uint32(foot[0:4]) != crc || le.Uint32(foot[4:8]) != isize) {
		return ErrChecksum
	}
	return nil
}

// bitOff converts an absolute bit offset into the GZIDX byte/bits pair:
// bit = cmp*8 - bits, with bits in 0..7.
func bitOff(bitPos int64) (cmp int64, bits uint8) {
	cmp = (bitPos + 7) / 8
	bits = uint8(cmp*8 - bitPos)
	return cmp, bits
}

// addCheckpoint appends a deterministic checkpoint to ix.
func addCheckpoint(ix *Index, bitPos, uncmp int64, window []byte) {
	cmp, bits := bitOff(bitPos)
	var w []byte
	if window != nil {
		if len(window) < ix.WindowSize {
			w = make([]byte, ix.WindowSize)
			copy(w[ix.WindowSize-len(window):], window)
		} else {
			w = append([]byte(nil), window[len(window)-ix.WindowSize:]...)
		}
	}
	ix.Points = append(ix.Points, Point{
		CmpOffset:   cmp,
		UncmpOffset: uncmp,
		Bits:        bits,
		Window:      w,
	})
}

// indexedDecoder decodes a gzip file (possibly multistream) or raw DEFLATE
// stream on one goroutine, starting at an arbitrary (bitPos, dict)
// checkpoint, and reports every block boundary to cp.
type indexedDecoder struct {
	ra          io.ReaderAt
	size        int64
	opts        options
	inf         *inflater
	cp          *checkpointer
	pending     []byte
	decodedPos  int64 // absolute uncompressed offset after all decoded bytes
	finished    bool
	endBit      int64 // set when finished: just past the stream's data
	err         error
	memberCrc   uint32
	memberSize  uint32
	verifyCRC   bool // for the current member
	multistream bool
}

// newIndexedDecoder starts decoding at bitPos. A nil dict means bitPos is a
// member start, so that member's CRC can be verified.
func newIndexedDecoder(ra io.ReaderAt, size int64, bitPos int64, dict []byte, opts options, cp *checkpointer) (*indexedDecoder, error) {
	d := &indexedDecoder{
		ra:          ra,
		size:        size,
		opts:        opts,
		cp:          cp,
		verifyCRC:   opts.VerifyCRC && dict == nil && !opts.raw,
		multistream: opts.Multistream,
	}
	inf, err := newInflater(ra, size, bitPos, dict, opts.WindowSize, d.sink)
	if err != nil {
		return nil, err
	}
	inf.pause = true
	inf.unchecked = opts.UnsafeDecode
	d.inf = inf
	return d, nil
}

// sink keeps a view into the ring: the inflater pauses after each flush and
// pump decodes more only once pending is empty.
func (d *indexedDecoder) sink(b []byte) error {
	d.pending = b
	d.decodedPos += int64(len(b))
	if d.verifyCRC {
		d.memberCrc = crc32.Update(d.memberCrc, crc32.IEEETable, b)
		d.memberSize += uint32(len(b))
	}
	return nil
}

func (d *indexedDecoder) window() []byte { return d.inf.dict.window(d.opts.WindowSize) }

// pump advances decoding until pending has some bytes, EOF, or error.
func (d *indexedDecoder) pump() error {
	for len(d.pending) == 0 && !d.finished && d.err == nil {
		if !d.inf.midBlock() {
			d.cp.block(d.inf.br.bitPos, d.decodedPos, d.window)
		}
		err := d.inf.nextBlock()
		if errors.Is(err, io.EOF) {
			d.finished = true
			break
		}
		if err != nil {
			d.err = err
			return err
		}
		if d.inf.final && !d.inf.midBlock() {
			if err := d.finishMember(); err != nil {
				d.err = err
				return err
			}
		}
	}
	// The call that finishes the stream can also have decoded its last
	// bytes: EOF only once they are taken.
	if d.err == nil && d.finished && len(d.pending) == 0 {
		return io.EOF
	}
	if d.err != nil {
		return d.err
	}
	return nil
}

// finishMember validates the trailer and positions the decoder at the next
// gzip member, if any.
func (d *indexedDecoder) finishMember() error {
	if d.opts.raw {
		return d.finish(d.inf.br.bitPos)
	}
	next, end, err := endMember(d.ra, d.size, d.inf.br.bitPos, d.verifyCRC, d.memberCrc, d.memberSize, d.multistream)
	if err != nil {
		return err
	}
	// Later members start at their header, so their CRC is checkable even
	// when this decoder began mid-member.
	d.verifyCRC = d.opts.VerifyCRC
	d.memberCrc, d.memberSize = 0, 0
	if next < 0 {
		return d.finish(end)
	}
	d.cp.member(next, d.decodedPos)
	inf, err := newInflater(d.ra, d.size, next, nil, d.opts.WindowSize, d.sink)
	if err != nil {
		return err
	}
	inf.pause = true
	inf.unchecked = d.opts.UnsafeDecode
	d.inf = inf
	return nil
}

func (d *indexedDecoder) finish(endBit int64) error {
	d.finished = true
	d.endBit = endBit
	d.cp.finish(d.decodedPos)
	return nil
}

func (d *indexedDecoder) setMultistream(v bool) { d.multistream = v }

func (d *indexedDecoder) end() int64 { return d.endBit }

// Close is a no-op: the decoder owns no goroutines.
func (d *indexedDecoder) Close() error { return nil }

// ReadBuffer returns buffered decoded bytes without copying. The returned
// slice is valid until the next call.
func (d *indexedDecoder) ReadBuffer() ([]byte, error) {
	for len(d.pending) == 0 && !d.finished {
		if err := d.pump(); err != nil {
			if err == io.EOF {
				return nil, io.EOF
			}
			return nil, err
		}
	}
	if len(d.pending) == 0 {
		return nil, io.EOF
	}
	b := d.pending
	d.pending = nil
	return b, nil
}

// Read pulls up to len(p) bytes into p.
func (d *indexedDecoder) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if len(d.pending) == 0 {
			if d.finished {
				break
			}
			if err := d.pump(); err != nil {
				return 0, err
			}
			if len(d.pending) == 0 {
				continue
			}
		}
		n := copy(p, d.pending)
		d.pending = d.pending[n:]
		return n, nil
	}
	return 0, io.EOF
}

// skip discards n bytes of decoded output.
func (d *indexedDecoder) skip(n int64) error {
	for n > 0 {
		if len(d.pending) == 0 {
			if d.finished {
				return io.EOF
			}
			if err := d.pump(); err != nil {
				if err == io.EOF {
					if len(d.pending) == 0 {
						return io.EOF
					}
				} else {
					return err
				}
			}
			if len(d.pending) == 0 {
				continue
			}
		}
		take := min(int64(len(d.pending)), n)
		d.pending = d.pending[take:]
		n -= take
	}
	return nil
}

// scanGzip walks all members of a gzip file, optionally recording a complete
// index and/or validating CRCs. It uses the streaming decoder to visit every
// block boundary.
func scanGzip(ra io.ReaderAt, size int64, opts options) (*Index, error) {
	if _, _, _, ok := isBGZFHeader(ra, size, 0); ok {
		return buildBGZFIndex(ra, size, opts)
	}
	_, deflateOff, err := parseMemberHeader(ra, size, 0)
	if err != nil {
		return nil, err
	}
	ix := opts.emptyIndex(size)
	d, err := newIndexedDecoder(ra, size, deflateOff*8, nil, opts, newCheckpointer(ix, opts.IndexSpacing, nil, false))
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 64*1024)
	for {
		_, err := d.Read(buf)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	ix.UncompressedSize = d.decodedPos
	if ix.SparseWindows {
		if err := ix.fillUsage(ra, size); err != nil {
			return nil, err
		}
	}
	return ix, nil
}

// BuildIndex scans a gzip file in memory-backed io.ReaderAt form and returns a
// complete index. The provided size must be the compressed file size.
func BuildIndex(r io.ReaderAt, size int64, opts ...Option) (*Index, error) {
	cfg, err := newOptions(opts)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative size", ErrInvalidOptions)
	}
	return scanGzip(r, size, cfg)
}

// BuildIndexReader builds an index from a non-seekable reader. It buffers the
// compressed input in memory.
func BuildIndexReader(r io.Reader, opts ...Option) (*Index, error) {
	if _, err := newOptions(opts); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	return BuildIndex(bytes.NewReader(data), int64(len(data)), opts...)
}

// sizeOfReader determines the size of r when it supports seeking; it restores
// the original offset. Returns -1 if unknown.
func sizeOfReader(r io.Reader) int64 {
	s, ok := r.(io.Seeker)
	if !ok {
		return -1
	}
	cur, err := s.Seek(0, io.SeekCurrent)
	if err != nil {
		return -1
	}
	end, err := s.Seek(0, io.SeekEnd)
	if err != nil {
		return -1
	}
	if _, err := s.Seek(cur, io.SeekStart); err != nil {
		return -1
	}
	return end
}

// readerSize resolves the compressed size of ra: the declared size when
// positive, otherwise the seeker end offset when ra is seekable, otherwise
// the size found by probing until ReadAt reports EOF (-1 if unknown).
func readerSize(ra io.ReaderAt, declared int64) int64 {
	if declared > 0 {
		return declared
	}
	if s, ok := ra.(io.Seeker); ok {
		if cur, err := s.Seek(0, io.SeekCurrent); err == nil {
			if end, err := s.Seek(0, io.SeekEnd); err == nil {
				if _, err := s.Seek(cur, io.SeekStart); err == nil && end >= 0 {
					return end
				}
			}
		}
	}
	const step = 256 << 10
	buf := make([]byte, step)
	var off int64
	for {
		n, err := ra.ReadAt(buf, off)
		off += int64(n)
		if n < len(buf) {
			if err == nil || err == io.EOF {
				return off
			}
			return -1
		}
		if err != nil {
			if err == io.EOF {
				return off
			}
			return -1
		}
	}
}

// NewReaderAt opens a gzip reader over a random-access source, enabling Seek,
// ReadAt, and indexed decoding.
func NewReaderAt(ra io.ReaderAt, size int64, opts ...Option) (*Reader, error) {
	cfg, err := newOptions(opts)
	if err != nil {
		return nil, err
	}
	return newReaderAt(ra, size, cfg)
}

func newReaderAt(ra io.ReaderAt, size int64, cfg options) (*Reader, error) {
	if size <= 0 {
		size = readerSize(ra, size)
	}
	z := &Reader{opts: cfg, multistream: cfg.Multistream}
	if err := z.open(io.NewSectionReader(ra, 0, size), nil); err != nil {
		return nil, err
	}
	z.ra, z.raSize = ra, size
	if cfg.Index != nil {
		if err := z.SetIndex(cfg.Index); err != nil {
			_ = z.Close()
			return nil, err
		}
	}
	return z, nil
}

// SetIndex attaches an index for Seek/ReadAt after validating it against the
// reader's known compressed size (when available).
func (z *Reader) SetIndex(ix *Index) error {
	if ix == nil {
		return ErrNoIndex
	}
	if z.ra == nil {
		return ErrNotSeekable
	}
	var compSize int64
	if z.raSize > 0 {
		compSize = z.raSize
	}
	if err := ix.Validate(compSize, 0); err != nil {
		return err
	}
	z.index = ix.Clone()
	z.cache = newChunkCache(z.opts.CacheSize)
	return nil
}

// Index returns the attached or captured index, or nil if none is available.
func (z *Reader) Index() (*Index, error) {
	if z.index == nil {
		return nil, ErrNoIndex
	}
	if z.index.SparseWindows && z.usageRA != nil {
		if err := z.index.fillUsage(z.usageRA, z.usageSize); err != nil {
			return nil, err
		}
	}
	return z.index.Clone(), nil
}

// ReadAt reads len(p) bytes from the uncompressed stream starting at off.
// It requires a random-access source and an index covering off.
func (z *Reader) ReadAt(p []byte, off int64) (int, error) {
	if z.ra == nil {
		return 0, ErrNotSeekable
	}
	if off < 0 {
		return 0, errors.New("gzip: negative offset")
	}
	if z.index == nil {
		return 0, ErrNoIndex
	}
	if len(p) == 0 {
		return 0, nil
	}
	if z.index.UncompressedSize > 0 && off >= z.index.UncompressedSize {
		return 0, io.EOF
	}
	// Decode whole checkpoint chunks (cached, with single-flight
	// deduplication) across chunk boundaries as needed. This makes ReadAt
	// safe for concurrent use.
	ci := z.index.findPoint(off)
	if ci < 0 {
		return 0, fmt.Errorf("%w: offset %d not covered", ErrNoIndex, off)
	}
	pts := z.index.Points
	total := 0
	cur := ci
	pos := off
	for total < len(p) {
		end := int64(-1)
		if cur+1 < len(pts) {
			end = pts[cur+1].UncmpOffset
		}
		if cur+1 < len(pts) && z.opts.Workers > 1 {
			z.prefetchChunk(pts, cur+1)
		}
		chunk, err := z.cache.getOrDecode(cur, func() ([]byte, error) {
			return decodeIndexChunk(z.ra, z.raSize, z.opts, pts, cur, end)
		})
		if err != nil {
			if errors.Is(err, io.EOF) && total > 0 {
				return total, io.EOF
			}
			return total, err
		}
		chunkStart := pts[cur].UncmpOffset
		rel := pos - chunkStart
		if rel >= 0 && rel < int64(len(chunk)) {
			n := copy(p[total:], chunk[rel:])
			total += n
			pos += int64(n)
		}
		if total >= len(p) {
			break
		}
		chunkEnd := chunkStart + int64(len(chunk))
		if chunkEnd <= pos {
			// This chunk did not reach pos (truncated or gap before the
			// next checkpoint): fall back to a direct decoder positioned
			// at pos so output remains correct or surfaces an error.
			d, derr := z.openDecoderAt(pos)
			if derr != nil {
				if errors.Is(derr, io.EOF) {
					return total, io.EOF
				}
				return total, derr
			}
			for total < len(p) {
				n, rerr := d.Read(p[total:])
				total += n
				if rerr != nil {
					if errors.Is(rerr, io.EOF) {
						return total, io.EOF
					}
					return total, rerr
				}
			}
			break
		}
		if cur+1 >= len(pts) {
			// Last chunk ended at EOF; if more was requested, report EOF.
			if total == 0 {
				return 0, io.EOF
			}
			return total, io.EOF
		}
		cur++
	}
	if total == 0 {
		return 0, io.EOF
	}
	return total, nil
}

// prefetchChunk launches an asynchronous decode of checkpoint chunk idx into
// the cache when it is not already present. Overlapping requests are
// deduplicated by cache.getOrDecode's single-flight logic.
func (z *Reader) prefetchChunk(pts []Point, idx int) {
	if z.cache == nil || idx < 0 || idx >= len(pts) {
		return
	}
	end := int64(-1)
	if idx+1 < len(pts) {
		end = pts[idx+1].UncmpOffset
	}
	if _, ok := z.cache.get(idx); ok {
		return
	}
	go func() {
		_, _ = z.cache.getOrDecode(idx, func() ([]byte, error) {
			return decodeIndexChunk(z.ra, z.raSize, z.opts, pts, idx, end)
		})
	}()
}

// openDecoderAt positions a fresh indexed decoder at absolute uncompressed
// offset off using the nearest checkpoint.
func (z *Reader) openDecoderAt(off int64) (*indexedDecoder, error) {
	pt, ok := z.index.FindPoint(off)
	if !ok {
		return nil, fmt.Errorf("%w: offset %d not covered", ErrNoIndex, off)
	}
	opts := z.opts
	opts.Multistream = z.multistream
	d, err := newIndexedDecoder(z.ra, z.raSize, pointBitPos(pt), pt.Window, opts, nil)
	if err != nil {
		return nil, err
	}
	if skip := off - pt.UncmpOffset; skip > 0 {
		if err := d.skip(skip); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// Seek implements io.Seeker over the uncompressed stream. It requires a
// random-access source; offsets other than 0 and the current position also
// require an index.
func (z *Reader) Seek(offset int64, whence int) (int64, error) {
	if z.closed {
		return 0, ErrClosed
	}
	if z.ra == nil {
		return 0, ErrNotSeekable
	}
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = z.pos + offset
	case io.SeekEnd:
		if z.index == nil {
			return 0, ErrNoIndex
		}
		abs = z.index.UncompressedSize + offset
	default:
		return 0, errors.New("gzip: invalid whence")
	}
	if abs < 0 {
		return 0, errors.New("gzip: negative position")
	}
	if abs == z.pos {
		return abs, nil
	}
	if abs == 0 {
		// Restart on the full pipeline rather than a single-threaded
		// checkpoint decoder.
		reuse := z.closeDecoder()
		if err := z.open(io.NewSectionReader(z.ra, 0, z.raSize), reuse); err != nil {
			return 0, err
		}
		z.pos = 0
		return 0, nil
	}
	if z.index == nil {
		return 0, ErrNoIndex
	}
	d, err := z.openDecoderAt(abs)
	if err != nil {
		return 0, err
	}
	z.closeDecoder()
	z.dec, z.eof = d, false
	z.pos = abs
	return abs, nil
}

// Tell returns the current uncompressed offset of the next Read.
func (z *Reader) Tell() int64 { return z.pos }
