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
	if len(p) == 0 {
		return 0, nil
	}
	if off < s.base {
		return 0, errors.New("gzip: non-monotonic sequential read")
	}
	if off > s.base {
		drop := off - s.base
		if drop >= int64(len(s.buf)) {
			remain := drop - int64(len(s.buf))
			s.buf = s.buf[:0]
			s.base = off
			if remain > 0 {
				if s.err != nil {
					return 0, s.err
				}
				if s.eof {
					return 0, io.EOF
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
	if len(s.buf) < len(p) && !s.eof && s.err == nil {
		if cap(s.buf) < len(p) {
			nb := make([]byte, len(s.buf), max(len(p), 2*cap(s.buf)))
			copy(nb, s.buf)
			s.buf = nb
		}
		valid := len(s.buf)
		s.buf = s.buf[:len(p)]
		for valid < len(p) && !s.eof && s.err == nil {
			n, rerr := s.r.Read(s.buf[valid:])
			valid += n
			if rerr != nil {
				if rerr == io.EOF {
					s.eof = true
				} else {
					s.err = rerr
				}
			}
			if n == 0 && rerr == nil {
				break
			}
		}
		s.buf = s.buf[:valid]
	}
	n := copy(p, s.buf)
	if n < len(p) {
		if s.err != nil {
			return n, s.err
		}
		if s.eof {
			return n, io.EOF
		}
		return n, io.ErrNoProgress
	}
	return n, nil
}

// remainingFrom returns buffered bytes at and after off, then trims the
// buffer to end at off.
func (s *seqReaderAt) remainingFrom(off int64) []byte {
	if off < s.base || off > s.base+int64(len(s.buf)) {
		return nil
	}
	i := int(off - s.base)
	out := s.buf[i:]
	s.buf = s.buf[:i]
	return out
}

// seqDecoder is the sequential deflate decompressor used by the non-parallel
// path. It wraps our own inflater over a forward-only source.
type seqDecoder struct {
	pb       *pushbackReader
	adapter  *seqReaderAt
	inf      *inflater
	chunks   [][]byte
	head     int
	off      int
	free     [][]byte
	finished bool
	err      error

	ws       int   // window kept for checkpoints
	produced int64 // bytes decoded since Reset
	// block, when set, is called before each block with its bit offset from
	// the last Reset and the bytes decoded before it.
	block func(bit, produced int64)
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
	d.chunks = d.chunks[:0]
	d.head = 0
	d.off = 0
	d.finished = false
	d.err = nil
	d.produced = 0
	d.inf = &inflater{
		br: newBitReader(d.adapter, -1, 0),
		sink: func(b []byte) error {
			if len(b) == 0 {
				return nil
			}
			var c []byte
			if n := len(d.free); n > 0 {
				c = d.free[n-1]
				d.free = d.free[:n-1]
				if cap(c) < len(b) {
					c = make([]byte, len(b))
				} else {
					c = c[:len(b)]
				}
			} else {
				c = make([]byte, len(b))
			}
			copy(c, b)
			d.chunks = append(d.chunks, c)
			d.produced += int64(len(b))
			return nil
		},
	}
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
	rest := d.adapter.remainingFrom(br.nextSrc)
	if len(rest) > 0 {
		tail = append(tail, rest...)
	}
	d.pb.unread(tail)
}

func (d *seqDecoder) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if d.err != nil {
		return 0, d.err
	}
	d.advance()
	for d.head == len(d.chunks) {
		if d.finished {
			return 0, io.EOF
		}
		// Only now, with all earlier output returned, so a checkpoint never
		// runs ahead of the caller.
		if d.block != nil {
			d.block(d.inf.br.bitPos, d.produced)
		}
		err := d.inf.nextBlock()
		if err != nil {
			if errors.Is(err, io.EOF) {
				d.finish()
				if d.head == len(d.chunks) {
					return 0, io.EOF
				}
				break
			}
			d.err = err
			return 0, err
		}
		if d.inf.final {
			d.finish()
			if d.head == len(d.chunks) {
				return 0, io.EOF
			}
			break
		}
		d.advance()
	}
	c := d.chunks[d.head]
	n := copy(p, c[d.off:])
	d.off += n
	d.advance()
	return n, nil
}

// advance recycles fully consumed chunks at the head of the queue.
func (d *seqDecoder) advance() {
	for d.head < len(d.chunks) && d.off == len(d.chunks[d.head]) {
		d.free = append(d.free, d.chunks[d.head])
		d.chunks[d.head] = nil
		d.head++
		d.off = 0
	}
	if d.head == len(d.chunks) {
		d.chunks = d.chunks[:0]
		d.head = 0
	} else if d.head > 32 && d.head*2 >= len(d.chunks) {
		d.chunks = append(d.chunks[:0], d.chunks[d.head:]...)
		d.head = 0
	}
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
