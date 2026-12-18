package gzip

import (
	"bufio"
	"compress/flate"
	"errors"
	"io"
)

// pushbackReader wraps a sequential reader and allows bytes that were read
// ahead by the deflate decoder to be pushed back for the gzip trailer and
// following member.
type pushbackReader struct {
	r   io.Reader
	buf []byte
	off int64 // bytes consumed net of unread
}

func newPushbackReader(r io.Reader) *pushbackReader {
	if br, ok := r.(flateReader); ok {
		return &pushbackReader{r: br}
	}
	return &pushbackReader{r: bufio.NewReader(r)}
}

func (p *pushbackReader) Read(b []byte) (int, error) {
	if len(p.buf) > 0 {
		n := copy(b, p.buf)
		p.buf = p.buf[n:]
		p.off += int64(n)
		return n, nil
	}
	n, err := p.r.Read(b)
	p.off += int64(n)
	return n, err
}

func (p *pushbackReader) ReadByte() (byte, error) {
	if len(p.buf) > 0 {
		c := p.buf[0]
		p.buf = p.buf[1:]
		p.off++
		return c, nil
	}
	if br, ok := p.r.(io.ByteReader); ok {
		c, err := br.ReadByte()
		if err == nil {
			p.off++
		}
		return c, err
	}
	var b [1]byte
	if _, err := io.ReadFull(p.r, b[:]); err != nil {
		return 0, err
	}
	p.off++
	return b[0], nil
}

func (p *pushbackReader) unread(b []byte) {
	if len(b) == 0 {
		return
	}
	p.off -= int64(len(b))
	if len(p.buf) == 0 {
		p.buf = b
		return
	}
	nb := make([]byte, len(b)+len(p.buf))
	copy(nb, b)
	copy(nb[len(b):], p.buf)
	p.buf = nb
}

// seqReaderAt adapts a forward-only io.Reader into the io.ReaderAt interface
// expected by bitReader. Reads must be monotonic; bytes read ahead are kept so
// they can be pushed back at the end of a deflate member.
type seqReaderAt struct {
	r    io.Reader
	base int64
	buf  []byte
	eof  bool
	err  error
}

func newSeqReaderAt(r io.Reader) *seqReaderAt {
	return &seqReaderAt{r: r}
}

// ReadAt fills p with bytes starting at off. off must be >= base and must not
// move backwards; bitReader only issues forward sequential requests.
func (s *seqReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n := 0
	for n < len(p) {
		b, err := s.viewAt(off+int64(n), len(p)-n)
		n += copy(p[n:], b)
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// viewAt returns up to n buffered bytes at off without copying them; they
// stay valid until the next call. It reads from the source only when nothing
// is buffered at off, so a short result without an error is possible after
// adopting a previous member's read-ahead.
func (s *seqReaderAt) viewAt(off int64, n int) ([]byte, error) {
	if off < s.base {
		return nil, errors.New("gzip: non-monotonic sequential read")
	}
	if off > s.base {
		drop := off - s.base
		if drop >= int64(len(s.buf)) {
			remain := drop - int64(len(s.buf))
			s.buf = s.buf[:0]
			s.base = off
			if remain > 0 {
				if s.err != nil {
					return nil, s.err
				}
				if s.eof {
					return nil, io.EOF
				}
				if _, derr := io.CopyN(io.Discard, s.r, remain); derr != nil {
					if derr == io.EOF || derr == io.ErrUnexpectedEOF {
						s.eof = true
					} else {
						s.err = derr
					}
				}
			}
		} else {
			s.buf = s.buf[drop:]
			s.base = off
		}
	}
	if len(s.buf) == 0 && !s.eof && s.err == nil {
		if cap(s.buf) < n {
			nb := make([]byte, len(s.buf), max(n, 2*cap(s.buf)))
			copy(nb, s.buf)
			s.buf = nb
		}
		valid := len(s.buf)
		s.buf = s.buf[:n]
		for valid < n && !s.eof && s.err == nil {
			k, rerr := s.r.Read(s.buf[valid:])
			valid += k
			if rerr != nil {
				if rerr == io.EOF {
					s.eof = true
				} else {
					s.err = rerr
				}
			}
			if k == 0 && rerr == nil {
				break
			}
		}
		s.buf = s.buf[:valid]
	}
	if len(s.buf) >= n {
		return s.buf[:n], nil
	}
	if len(s.buf) > 0 {
		return s.buf, nil
	}
	if s.err != nil {
		return s.buf, s.err
	}
	if s.eof {
		return s.buf, io.EOF
	}
	return s.buf, io.ErrNoProgress
}

// remainingFrom returns buffered bytes at and after off, then trims the
// buffer to end at off. ok is false when off is outside the buffer.
func (s *seqReaderAt) remainingFrom(off int64) (out []byte, ok bool) {
	if off < s.base || off > s.base+int64(len(s.buf)) {
		return nil, false
	}
	i := int(off - s.base)
	out = s.buf[i:]
	s.buf = s.buf[:i]
	return out, true
}

// seqDecoder is the sequential deflate decompressor used by the non-parallel
// path. It wraps our own inflater over a forward-only source.
type seqDecoder struct {
	pb       *pushbackReader
	adapter  *seqReaderAt
	inf      *inflater
	pending  []byte // decoded bytes not yet returned; a view into the ring
	finished bool
	err      error

	ws       int   // window kept for checkpoints
	produced int64 // bytes decoded since Reset
	// block, when set, is called before each block with its bit offset from
	// the last Reset and the bytes decoded before it.
	block func(bit, produced int64)
	sink  func([]byte) error
}

func newSeqDecoder(pb *pushbackReader, windowSize int) *seqDecoder {
	d := &seqDecoder{pb: pb, ws: max(windowSize, maxMatchOffset)}
	_ = d.Reset(pb, nil)
	return d
}

func (d *seqDecoder) Reset(r io.Reader, dict []byte) error {
	_ = dict
	if pb, ok := r.(*pushbackReader); ok {
		// Trailer bytes read ahead must go back to this source, not the
		// one from a previous Reset.
		d.pb = pb
	}
	d.adapter = newSeqReaderAt(r)
	if pb, ok := r.(*pushbackReader); ok && len(pb.buf) > 0 {
		// Take over the previous member's read-ahead rather than copying it
		// through Read: with many tiny members that copy dominates.
		d.adapter.buf = pb.buf
		pb.off += int64(len(pb.buf))
		pb.buf = nil
	}
	d.pending = nil
	d.finished = false
	d.err = nil
	d.produced = 0
	// The previous member's output has all been returned, so its ring can
	// be reused.
	// Reusing the inflater keeps per-member allocation off streams of many
	// tiny members.
	if d.inf == nil {
		d.inf = &inflater{}
		d.sink = func(b []byte) error {
			d.pending = b
			d.produced += int64(len(b))
			return nil
		}
	}
	d.inf.reset(newBitReader(d.adapter, -1, 0))
	d.inf.pause, d.inf.sink = true, d.sink
	d.inf.dict.init(d.ws, nil)
	if err := d.inf.br.init(0); err != nil {
		d.err = err
		return err
	}
	return nil
}

// finish positions the underlying reader at the byte after the deflate
// stream. Leftover bytes still held in the bit reader's accumulator and
// buffer are pushed back so the gzip trailer and following member can be read.
func (d *seqDecoder) finish() {
	if d.finished {
		return
	}
	d.finished = true
	br := d.inf.br
	endBit := br.bitPos
	endByte := (endBit + 7) / 8
	// The bytes still in the accumulator are normally still buffered just
	// before nextSrc; push back a view of the buffer from endByte, which
	// the next member's adapter adopts.
	if rest, ok := d.adapter.remainingFrom(endByte); ok {
		d.pb.unread(rest)
		return
	}
	var tail []byte
	if avail := (endBit + int64(br.nb)) - endByte*8; avail >= 8 {
		shift := uint(endByte*8 - endBit)
		nbytes := int(avail / 8)
		v := br.b >> shift
		tail = make([]byte, nbytes)
		for i := 0; i < nbytes; i++ {
			tail[i] = byte(v >> (8 * uint(i)))
		}
	}
	rest, _ := d.adapter.remainingFrom(br.nextSrc)
	if len(rest) > 0 {
		tail = append(tail, rest...)
	}
	d.pb.unread(tail)
}

func (d *seqDecoder) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := d.fill(); err != nil {
		return 0, err
	}
	n := copy(p, d.pending)
	d.pending = d.pending[n:]
	return n, nil
}

// ReadBuffer returns the next decoded bytes without copying; the slice is
// valid until the next call on the decoder.
func (d *seqDecoder) ReadBuffer() ([]byte, error) {
	if err := d.fill(); err != nil {
		return nil, err
	}
	b := d.pending
	d.pending = nil
	return b, nil
}

// fill decodes until pending holds bytes, returning io.EOF at the end of
// the stream.
func (d *seqDecoder) fill() error {
	if d.err != nil {
		return d.err
	}
	for len(d.pending) == 0 {
		if d.finished {
			return io.EOF
		}
		// Only at a block boundary with all earlier output returned, so a
		// checkpoint never runs ahead of the caller.
		if d.block != nil && !d.inf.midBlock() {
			d.block(d.inf.br.bitPos, d.produced)
		}
		if err := d.inf.nextBlock(); err != nil {
			if !errors.Is(err, io.EOF) {
				d.err = err
				return err
			}
			d.finish()
		} else if d.inf.final && !d.inf.midBlock() {
			d.finish()
		}
	}
	return nil
}

func (d *seqDecoder) window() []byte { return d.inf.dict.window(d.ws) }

// endBit is the bit offset, from the last Reset, just past the final block.
func (d *seqDecoder) endBit() int64 { return d.inf.br.bitPos }

func (d *seqDecoder) Close() error {
	if d.err != nil && !errors.Is(d.err, io.EOF) {
		return d.err
	}
	return nil
}

var _ flate.Resetter = (*seqDecoder)(nil)
