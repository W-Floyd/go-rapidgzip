package gzip

import (
	"bufio"
	"compress/flate"
	"encoding/binary"
	"errors"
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

func newFlateReader(r io.Reader) flateReader {
	if rr, ok := r.(flateReader); ok {
		return rr
	}
	return bufio.NewReader(r)
}

// Reader reads uncompressed data from a gzip-format stream.
//
// In general, a gzip file can be a concatenation of gzip members; Read
// returns the concatenation of their uncompressed data. In that case the
// Reader's Header is updated for each member as it is reached.
type Reader struct {
	Header       // valid after NewReader or Reader.Reset
	r            flateReader
	decompressor io.ReadCloser
	digest       uint32 // CRC-32, IEEE polynomial (section 8)
	size         uint32 // Uncompressed size (section 2.3.1)
	buf          [512]byte
	err          error
	multistream  bool

	// opts holds configuration. It is preserved across Reset.
	opts Options
	// parallel, when non-nil, is the active parallel decode pipeline.
	// When nil, decoding uses the sequential path.
	parallel *parallelReader
	// resetReader remembers the reader passed to the last Reset so that
	// NewReaderWithOptions/NewReaderAt can replay it after applying options.
	pendingOpts []Option
	// raw indicates a bare DEFLATE stream (no gzip framing).
	raw bool

	// Random-access/indexed state.
	ra      io.ReaderAt
	raSize  int64
	index   *Index
	idxDec  *indexedDecoder
	indexed bool
	pos     int64
	cache   *chunkCache
	zeroBuf []byte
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
	cfg := DefaultOptions()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	z := &Reader{opts: cfg}
	if err := z.Reset(r); err != nil {
		return nil, err
	}
	return z, nil
}

// Reset discards the Reader's state and makes it equivalent to the result of
// its original state from NewReader, but reading from r instead.
func (z *Reader) Reset(r io.Reader) error {
	z.stopParallel()
	return z.resetSequential(r)
}

func (z *Reader) resetSequential(r io.Reader) error {
	decompressor := z.decompressor
	opts := z.opts
	*z = Reader{
		decompressor: decompressor,
		multistream:  opts.Multistream,
		opts:         opts,
	}
	if rr, ok := r.(flateReader); ok {
		z.r = newPushbackReader(rr)
	} else {
		z.r = newPushbackReader(bufio.NewReader(r))
	}
	// Parallel pipeline may be used when the input supports random access.
	if z.opts.Workers != 1 {
		if ra, ok := r.(io.ReaderAt); ok {
			if size := sizeOfReader(r); size >= 0 {
				var ix *Index
				if z.opts.KeepIndex {
					ws := z.opts.WindowSize
					if ws <= 0 {
						ws = maxMatchOffset
					}
					spacing := z.opts.IndexSpacing
					if spacing <= 0 {
						spacing = 1 << 20
					}
					ix = &Index{
						CompressedSize: size,
						Spacing:        spacing,
						WindowSize:     ws,
					}
				}
				if p, err := newParallelReader(ra, 0, size, z.opts, ix); err == nil {
					z.parallel = p
					if ix != nil {
						z.index = ix
					}
					z.Header = p.header()
					return nil
				}
			}
		}
	}
	// Non-seekable inputs with multiple workers use bounded read-ahead
	// parallel speculative decoding.
	if z.opts.Workers != 1 {
		var ix *Index
		if z.opts.KeepIndex {
			ws := z.opts.WindowSize
			if ws <= 0 {
				ws = maxMatchOffset
			}
			spacing := z.opts.IndexSpacing
			if spacing <= 0 {
				spacing = 1 << 20
			}
			ix = &Index{
				CompressedSize: 0,
				Spacing:        spacing,
				WindowSize:     ws,
				SparseWindows:  z.opts.SparseWindows,
			}
		}
		if sd, hdr, err := newStreamDecoder(r, z.opts, ix); err == nil {
			z.parallel = &parallelReader{dec: sd.dec, hdr: hdr, ms: z.opts.Multistream, stream: sd}
			if ix != nil {
				z.index = ix
			}
			z.Header = hdr
			return nil
		}
	}
	z.Header, z.err = z.readHeader()
	if z.err == nil && z.opts.KeepIndex {
		if ra, ok := r.(io.ReaderAt); ok {
			size := sizeOfReader(r)
			if size >= 0 {
				ws := z.opts.WindowSize
				if ws <= 0 {
					ws = maxMatchOffset
				}
				spacing := z.opts.IndexSpacing
				if spacing <= 0 {
					spacing = 1 << 20
				}
				z.index = &Index{
					CompressedSize: size,
					Spacing:        spacing,
					WindowSize:     ws,
				}
				z.ra = ra
				z.raSize = size
				// Deflate starts after the first member header.
				_, deflateOff, herr := parseMemberHeader(ra, size, 0)
				if herr == nil {
					d, derr := newIndexedDecoder(ra, size, deflateOff*8, nil, z.opts, z.index, true)
					if derr == nil {
						z.idxDec = d
						z.indexed = true
						z.pos = 0
						// Read() takes the idxDec path; do not re-read the header.
						return nil
					}
				}
				z.index = nil
			}
		}
	}
	return z.err
}

// Multistream controls whether the reader supports multistream files.
func (z *Reader) Multistream(ok bool) {
	z.multistream = ok
	if z.parallel != nil {
		z.parallel.setMultistream(ok)
	}
}

func (z *Reader) readString() (string, error) {
	var err error
	needConv := false
	for i := 0; ; i++ {
		if i >= len(z.buf) {
			return "", ErrHeader
		}
		z.buf[i], err = z.r.ReadByte()
		if err != nil {
			return "", err
		}
		if z.buf[i] > 0x7f {
			needConv = true
		}
		if z.buf[i] == 0 {
			z.digest = crc32.Update(z.digest, crc32.IEEETable, z.buf[:i+1])
			if needConv {
				s := make([]rune, 0, i)
				for _, v := range z.buf[:i] {
					s = append(s, rune(v))
				}
				return string(s), nil
			}
			return string(z.buf[:i]), nil
		}
	}
}

func (z *Reader) readHeader() (hdr Header, err error) {
	if _, err = io.ReadFull(z.r, z.buf[:10]); err != nil {
		return hdr, err
	}
	if z.buf[0] != gzipID1 || z.buf[1] != gzipID2 || z.buf[2] != gzipDeflate {
		return hdr, ErrHeader
	}
	flg := z.buf[3]
	if t := int64(le.Uint32(z.buf[4:8])); t > 0 {
		hdr.ModTime = time.Unix(t, 0)
	}
	hdr.OS = z.buf[9]
	z.digest = crc32.ChecksumIEEE(z.buf[:10])

	if flg&flagExtra != 0 {
		if _, err = io.ReadFull(z.r, z.buf[:2]); err != nil {
			return hdr, noEOF(err)
		}
		z.digest = crc32.Update(z.digest, crc32.IEEETable, z.buf[:2])
		data := make([]byte, le.Uint16(z.buf[:2]))
		if _, err = io.ReadFull(z.r, data); err != nil {
			return hdr, noEOF(err)
		}
		z.digest = crc32.Update(z.digest, crc32.IEEETable, data)
		hdr.Extra = data
	}

	var s string
	if flg&flagName != 0 {
		if s, err = z.readString(); err != nil {
			return hdr, noEOF(err)
		}
		hdr.Name = s
	}

	if flg&flagComment != 0 {
		if s, err = z.readString(); err != nil {
			return hdr, noEOF(err)
		}
		hdr.Comment = s
	}

	if flg&flagHdrCrc != 0 {
		if _, err = io.ReadFull(z.r, z.buf[:2]); err != nil {
			return hdr, noEOF(err)
		}
		digest := le.Uint16(z.buf[:2])
		if digest != uint16(z.digest) {
			return hdr, ErrHeader
		}
	}

	z.digest = 0
	if z.decompressor == nil {
		pb, ok := z.r.(*pushbackReader)
		if !ok {
			pb = newPushbackReader(z.r)
			z.r = pb
		}
		z.decompressor = newSeqDecoder(pb)
	} else if rr, ok := z.decompressor.(flate.Resetter); ok {
		rr.Reset(z.r, nil)
	}
	return hdr, nil
}

// ReadBuffer returns the next decoded chunk without copying when the active
// decode path produces whole chunks. The returned slice is owned by the
// Reader and is valid only until the next call to Read, ReadBuffer, Seek,
// Reset, or Close. Returns (nil, io.EOF) at end of stream.
func (z *Reader) ReadBuffer() ([]byte, error) {
	if z.indexed && z.idxDec != nil {
		b, err := z.idxDec.takePending()
		z.pos += int64(len(b))
		if len(b) > 0 {
			return b, nil
		}
		return nil, err
	}
	if z.parallel != nil {
		b, err := z.parallel.ReadBuffer()
		z.pos += int64(len(b))
		if len(b) > 0 {
			return b, nil
		}
		return nil, err
	}
	if z.zeroBuf == nil {
		z.zeroBuf = make([]byte, 64<<10)
	}
	n, err := z.Read(z.zeroBuf)
	if n > 0 {
		return z.zeroBuf[:n], nil
	}
	return nil, err
}

// Read implements io.Reader, reading uncompressed bytes from its underlying reader.
func (z *Reader) Read(p []byte) (n int, err error) {
	if z.indexed && z.idxDec != nil {
		n, err := z.idxDec.read(p)
		z.pos += int64(n)
		return n, err
	}
	if z.parallel != nil {
		return z.parallel.Read(p)
	}
	if z.err != nil {
		return 0, z.err
	}
	if z.raw {
		n, z.err = z.decompressor.Read(p)
		return n, z.err
	}

	for n == 0 {
		n, z.err = z.decompressor.Read(p)
		z.digest = crc32.Update(z.digest, crc32.IEEETable, p[:n])
		z.size += uint32(n)
		if z.err != io.EOF {
			return n, z.err
		}

		// Finished file; check checksum and size.
		if _, err := io.ReadFull(z.r, z.buf[:8]); err != nil {
			z.err = noEOF(err)
			return n, z.err
		}
		digest := le.Uint32(z.buf[:4])
		size := le.Uint32(z.buf[4:8])
		if digest != z.digest || size != z.size {
			z.err = ErrChecksum
			return n, z.err
		}
		z.digest, z.size = 0, 0

		if !z.multistream {
			z.err = io.EOF
			return n, io.EOF
		}
		z.err = nil

		if _, z.err = z.readHeader(); z.err != nil {
			return n, z.err
		}
	}

	return n, nil
}

// Close closes the Reader. It does not close the underlying reader.
// In order for the GZIP checksum to be verified, the reader must be fully
// consumed until the io.EOF.
func (z *Reader) Close() error {
	z.stopParallel()
	if z.decompressor == nil {
		return nil
	}
	return z.decompressor.Close()
}

// usesParallel reports whether the active decode path is parallel.
func (z *Reader) usesParallel() bool { return z.parallel != nil }

func (z *Reader) stopParallel() {
	if z.parallel != nil {
		z.parallel.Close()
		z.parallel = nil
	}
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
