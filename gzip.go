package gzip

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"
)

const (
	gzipID1     = 0x1f
	gzipID2     = 0x8b
	gzipDeflate = 8
	flagText    = 1 << 0
	flagHdrCrc  = 1 << 1
	flagExtra   = 1 << 2
	flagName    = 1 << 3
	flagComment = 1 << 4
)

var (
	// ErrChecksum is returned when reading GZIP data that has an invalid checksum.
	ErrChecksum = errors.New("gzip: invalid checksum")
	// ErrHeader is returned when reading GZIP data that has an invalid header.
	ErrHeader = errors.New("gzip: invalid header")
)

var le = binary.LittleEndian

// noEOF converts io.EOF to io.ErrUnexpectedEOF.
func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// The gzip file stores a header giving metadata about the compressed file.
// That header is exposed as the fields of the [Reader] struct.
//
// Strings must be UTF-8 encoded and may only contain Unicode code points
// U+0001 through U+00FF, due to limitations of the GZIP file format.
type Header struct {
	Comment string    // comment
	Extra   []byte    // "extra data"
	ModTime time.Time // modification time
	Name    string    // file name
	OS      byte      // operating system type
}

type flateReader interface {
	io.Reader
	io.ByteReader
}

// decoder is one decode path behind a Reader: sequential (seqReader),
// speculative parallel (parallelReader) or checkpoint-based (indexedDecoder).
type decoder interface {
	io.ReadCloser
	// ReadBuffer returns the next decoded bytes without copying; the slice
	// is valid until the next call on the decoder.
	ReadBuffer() ([]byte, error)
	setMultistream(bool)
	// end returns the bit just past the stream's data once the decoder has
	// returned io.EOF.
	end() int64
}

// Reader reads uncompressed data from a gzip-format stream.
//
// In general, a gzip file can be a concatenation of gzip members; Read
// returns the concatenation of their uncompressed data. In that case the
// Reader's Header is updated for each member as it is reached.
type Reader struct {
	Header // valid after NewReader or Reader.Reset

	opts        options // preserved across Reset
	multistream bool
	dec         decoder
	pos         int64 // uncompressed offset of the next byte returned
	eof         bool  // dec has returned io.EOF
	closed      bool

	// Random access, set by NewReaderAt and NewRawReaderAt.
	ra     io.ReaderAt
	raSize int64
	index  *Index
	cache  *chunkCache

	// The compressed stream a captured sparse index computes its window usage
	// from (Index), on every path that reads one.
	usageRA   io.ReaderAt
	usageSize int64
}

// NewReader creates a new Reader reading the given reader.
// If r does not also implement io.ByteReader, the decompressor may read
// more data than necessary from r.
//
// It is the caller's responsibility to call Reader.Close when done.
func NewReader(r io.Reader) (*Reader, error) {
	return NewReaderWithOptions(r)
}

// NewReaderWithOptions creates a Reader with the given options. Parallel
// decompression is enabled by default when the input allows it.
func NewReaderWithOptions(r io.Reader, opts ...Option) (*Reader, error) {
	cfg, err := newOptions(opts)
	if err != nil {
		return nil, err
	}
	z := &Reader{opts: cfg, multistream: cfg.Multistream}
	if err := z.open(r, nil); err != nil {
		return nil, err
	}
	return z, nil
}

// Reset discards the Reader's state and makes it equivalent to the result of
// its original state from NewReader, but reading from r instead.
func (z *Reader) Reset(r io.Reader) error {
	reuse := z.closeDecoder()
	*z = Reader{opts: z.opts, multistream: z.opts.Multistream}
	return z.open(r, reuse)
}

// closeDecoder stops the active decoder and returns it when it is a
// seqReader, whose flate state can be reused.
func (z *Reader) closeDecoder() *seqReader {
	if z.dec == nil {
		return nil
	}
	_ = z.dec.Close()
	s, _ := z.dec.(*seqReader)
	z.dec = nil
	return s
}

// open selects a decode path for r, starting at uncompressed offset 0:
// parallel over io.ReaderAt, parallel over a bounded read-ahead buffer, or
// sequential. reuse, when non-nil, donates its flate state.
func (z *Reader) open(r io.Reader, reuse *seqReader) error {
	opts := z.opts
	opts.Multistream = z.multistream
	size := sizeOfReader(r)
	z.usageRA = nil
	if opts.KeepIndex && opts.SparseWindows {
		ra, ok := r.(io.ReaderAt)
		if !ok || size < 0 {
			return fmt.Errorf("%w: WithSparseWindows with WithKeepIndex needs an io.ReaderAt of known size: window usage is computed from the compressed stream", ErrInvalidOptions)
		}
		z.usageRA, z.usageSize = ra, size
	}
	if opts.LiveBlocks != nil {
		ra, ok := r.(io.ReaderAt)
		if !opts.raw || !ok || size < 0 || opts.Index != nil {
			return fmt.Errorf("%w: WithLiveBlocks needs NewRawReaderAt and no index", ErrInvalidOptions)
		}
		ix := opts.captureIndex(size)
		p, err := newParallelReader(ra, 0, size, opts, ix)
		if err != nil {
			return err
		}
		z.use(p, p.hdr, ix)
		return nil
	}
	if opts.Workers != 1 {
		if ra, ok := r.(io.ReaderAt); ok && size >= 0 {
			ix := opts.captureIndex(size)
			p, err := newParallelReader(ra, 0, size, opts, ix)
			if err != nil {
				return err
			}
			z.use(p, p.hdr, ix)
			return nil
		}
		ix := opts.captureIndex(size)
		p, err := newStreamParallelReader(r, opts, ix)
		if err != nil {
			return err
		}
		z.use(p, p.hdr, ix)
		return nil
	}
	if opts.KeepIndex || opts.LiveCheckpoints != nil {
		if ra, ok := r.(io.ReaderAt); ok && size >= 0 {
			var hdr Header
			var deflateOff int64
			if !opts.raw {
				var err error
				if hdr, deflateOff, err = parseMemberHeader(ra, size, 0); err != nil {
					return err
				}
			}
			ix := opts.captureIndex(size)
			cp := newCheckpointer(ix, opts.IndexSpacing, opts.LiveCheckpoints, opts.LiveCheckpointWindows)
			d, err := newIndexedDecoder(ra, size, deflateOff*8, nil, opts, cp)
			if err != nil {
				return err
			}
			z.use(d, hdr, ix)
			return nil
		}
	}
	s := reuse
	if s == nil {
		s = &seqReader{}
	}
	ix := opts.captureIndex(size)
	cp := newCheckpointer(ix, opts.IndexSpacing, opts.LiveCheckpoints, opts.LiveCheckpointWindows)
	hdr, err := s.reset(r, opts, cp)
	z.use(s, hdr, ix)
	return err
}

func (z *Reader) use(d decoder, hdr Header, ix *Index) {
	z.dec, z.Header, z.eof = d, hdr, false
	if ix != nil {
		z.index = ix
	}
}

// Multistream controls whether the reader supports multistream files.
func (z *Reader) Multistream(ok bool) {
	z.multistream = ok
	if z.dec != nil {
		z.dec.setMultistream(ok)
	}
}

// Read implements io.Reader, reading uncompressed bytes from its underlying reader.
func (z *Reader) Read(p []byte) (int, error) {
	if z.closed {
		return 0, ErrClosed
	}
	n, err := z.dec.Read(p)
	z.pos += int64(n)
	z.eof = err == io.EOF
	return n, err
}

// ReadBuffer returns the next decoded chunk without copying when the active
// decode path produces whole chunks. The returned slice is owned by the
// Reader and is valid only until the next call to Read, ReadBuffer, Seek,
// Reset, or Close. Returns (nil, io.EOF) at end of stream.
func (z *Reader) ReadBuffer() ([]byte, error) {
	if z.closed {
		return nil, ErrClosed
	}
	b, err := z.dec.ReadBuffer()
	z.pos += int64(len(b))
	z.eof = err == io.EOF
	if len(b) > 0 {
		return b, nil
	}
	return nil, err
}

// StreamEnd returns the compressed position, in bits from the start of the
// input, just past the decoded data: the end of the final deflate block of a
// raw stream, or of the last gzip member's trailer. ok is false until Read
// or ReadBuffer has returned io.EOF. (bit+7)/8 is the stream's length in
// bytes; any input after that was not decoded.
func (z *Reader) StreamEnd() (bit int64, ok bool) {
	if !z.eof || z.closed {
		return 0, false
	}
	return z.dec.end(), true
}

// Close closes the Reader. It does not close the underlying reader.
// In order for the GZIP checksum to be verified, the reader must be fully
// consumed until the io.EOF.
func (z *Reader) Close() error {
	z.closed = true
	if z.dec == nil {
		return nil
	}
	return z.dec.Close()
}

// WriteTo implements io.WriterTo for drop-in compatibility with code that
// relies on the writer fast path. It does not change Read semantics.
func (z *Reader) WriteTo(w io.Writer) (int64, error) {
	var total int64
	for {
		// ReadBuffer avoids copying whole chunks through a small staging
		// buffer on the parallel and indexed paths.
		data, err := z.ReadBuffer()
		if len(data) > 0 {
			nw, werr := w.Write(data)
			total += int64(nw)
			if werr != nil {
				return total, werr
			}
			if nw != len(data) {
				return total, io.ErrShortWrite
			}
		}
		if err != nil {
			if err == io.EOF {
				return total, nil
			}
			return total, err
		}
	}
}

// seqReader is the single-threaded decode path: compress/gzip's Reader
// logic over the in-house sequential inflater, which also decodes raw
// DEFLATE.
type seqReader struct {
	r           *pushbackReader
	dec         *seqDecoder
	digest      uint32 // CRC-32, IEEE polynomial (section 8)
	size        uint32 // Uncompressed size (section 2.3.1)
	buf         [512]byte
	err         error
	multistream bool
	raw         bool
	endBit      int64 // set at io.EOF: just past the stream's data

	cp         *checkpointer
	windowSize int
	total      int64 // bytes returned so far
	base       int64 // byte offset of the current deflate stream
	memberUnc  int64 // total at the current member's start
	started    bool  // a deflate stream has been started
	unchecked  bool  // WithUnsafeDecode
}

// reset prepares s to decode r and returns the first member's header. cp,
// which may be nil, receives every block boundary.
func (s *seqReader) reset(r io.Reader, opts options, cp *checkpointer) (Header, error) {
	*s = seqReader{
		r:           newPushbackReader(r),
		dec:         s.dec,
		multistream: opts.Multistream,
		raw:         opts.raw,
		endBit:      -1,
		cp:          cp,
		windowSize:  opts.WindowSize,
		unchecked:   opts.UnsafeDecode,
	}
	if s.raw {
		s.err = s.resetInflater()
		return Header{}, s.err
	}
	var hdr Header
	hdr, s.err = s.readHeader()
	return hdr, s.err
}

func (s *seqReader) setMultistream(ok bool) { s.multistream = ok }

func (s *seqReader) end() int64 { return s.endBit }

// resetInflater starts a deflate stream at the reader's current position.
func (s *seqReader) resetInflater() error {
	s.base, s.memberUnc = s.r.off, s.total
	if s.started {
		s.cp.member(s.base*8, s.total)
	}
	s.started = true
	if s.dec == nil || s.dec.ws != max(s.windowSize, maxMatchOffset) {
		s.dec = newSeqDecoder(s.r, s.windowSize)
	} else if err := s.dec.Reset(s.r, nil); err != nil {
		return err
	}
	s.dec.inf.unchecked = s.unchecked
	s.dec.block = nil
	if s.cp != nil {
		s.dec.block = s.block
	}
	return s.dec.err
}

func (s *seqReader) block(bit, produced int64) {
	s.cp.block(s.base*8+bit, s.memberUnc+produced, s.dec.window)
}

func (s *seqReader) readString() (string, error) {
	var err error
	needConv := false
	for i := 0; ; i++ {
		if i >= len(s.buf) {
			return "", ErrHeader
		}
		s.buf[i], err = s.r.ReadByte()
		if err != nil {
			return "", err
		}
		if s.buf[i] > 0x7f {
			needConv = true
		}
		if s.buf[i] == 0 {
			s.digest = crc32.Update(s.digest, crc32.IEEETable, s.buf[:i+1])
			if needConv {
				r := make([]rune, 0, i)
				for _, v := range s.buf[:i] {
					r = append(r, rune(v))
				}
				return string(r), nil
			}
			return string(s.buf[:i]), nil
		}
	}
}

func (s *seqReader) readHeader() (hdr Header, err error) {
	if _, err = io.ReadFull(s.r, s.buf[:10]); err != nil {
		return hdr, err
	}
	if s.buf[0] != gzipID1 || s.buf[1] != gzipID2 || s.buf[2] != gzipDeflate {
		return hdr, ErrHeader
	}
	flg := s.buf[3]
	if t := int64(le.Uint32(s.buf[4:8])); t > 0 {
		hdr.ModTime = time.Unix(t, 0)
	}
	hdr.OS = s.buf[9]
	s.digest = crc32.ChecksumIEEE(s.buf[:10])

	if flg&flagExtra != 0 {
		if _, err = io.ReadFull(s.r, s.buf[:2]); err != nil {
			return hdr, noEOF(err)
		}
		s.digest = crc32.Update(s.digest, crc32.IEEETable, s.buf[:2])
		data := make([]byte, le.Uint16(s.buf[:2]))
		if _, err = io.ReadFull(s.r, data); err != nil {
			return hdr, noEOF(err)
		}
		s.digest = crc32.Update(s.digest, crc32.IEEETable, data)
		hdr.Extra = data
	}

	var str string
	if flg&flagName != 0 {
		if str, err = s.readString(); err != nil {
			return hdr, noEOF(err)
		}
		hdr.Name = str
	}

	if flg&flagComment != 0 {
		if str, err = s.readString(); err != nil {
			return hdr, noEOF(err)
		}
		hdr.Comment = str
	}

	if flg&flagHdrCrc != 0 {
		if _, err = io.ReadFull(s.r, s.buf[:2]); err != nil {
			return hdr, noEOF(err)
		}
		digest := le.Uint16(s.buf[:2])
		if digest != uint16(s.digest) {
			return hdr, ErrHeader
		}
	}

	s.digest = 0
	return hdr, s.resetInflater()
}

func (s *seqReader) Read(p []byte) (int, error) {
	b, err := s.read(p)
	return len(b), err
}

func (s *seqReader) ReadBuffer() ([]byte, error) { return s.read(nil) }

// read returns decoded bytes copied into p or, for a nil p, the decoder's
// own buffer, valid until the next call.
func (s *seqReader) read(p []byte) (b []byte, err error) {
	if s.err != nil {
		return nil, s.err
	}
	defer func() {
		s.total += int64(len(b))
		if s.err == io.EOF {
			s.cp.finish(s.total)
		}
	}()
	next := func() ([]byte, error) {
		if p == nil {
			return s.dec.ReadBuffer()
		}
		n, err := s.dec.Read(p)
		return p[:n], err
	}
	if s.raw {
		b, s.err = next()
		if s.err == io.EOF {
			s.endBit = s.dec.endBit()
		}
		return b, s.err
	}

	for len(b) == 0 {
		b, s.err = next()
		s.digest = crc32.Update(s.digest, crc32.IEEETable, b)
		s.size += uint32(len(b))
		if s.err != io.EOF {
			return b, s.err
		}
		// Finished file; check checksum and size.
		if _, err := io.ReadFull(s.r, s.buf[:8]); err != nil {
			s.err = noEOF(err)
			return b, s.err
		}
		digest := le.Uint32(s.buf[:4])
		size := le.Uint32(s.buf[4:8])
		if digest != s.digest || size != s.size {
			s.err = ErrChecksum
			return b, s.err
		}
		s.digest, s.size = 0, 0

		end := s.r.off * 8
		if !s.multistream {
			s.endBit, s.err = end, io.EOF
			return b, io.EOF
		}
		s.err = nil

		if _, s.err = s.readHeader(); s.err != nil {
			if s.err == io.EOF {
				s.endBit = end
			}
			return b, s.err
		}
	}

	return b, nil
}

func (s *seqReader) Close() error {
	if s.dec == nil {
		return nil
	}
	return s.dec.Close()
}
