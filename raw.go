package gzip

import (
	"bufio"
	"compress/flate"
	"io"
)

// NewRawReader creates a Reader that decodes a bare DEFLATE (RFC 1951)
// stream, without gzip framing. The header is empty, checksum verification
// is disabled, and any bytes after the final block are ignored.
//
// It is the caller's responsibility to call Reader.Close when done.
func NewRawReader(r io.Reader, opts ...Option) (*Reader, error) {
	cfg := DefaultOptions()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	cfg.raw = true
	cfg.Multistream = false
	z := &Reader{opts: cfg}
	if err := z.resetRaw(r); err != nil {
		return nil, err
	}
	return z, nil
}

// NewRawReaderAt creates a Reader over a random-access bare DEFLATE stream.
// Sequential Reads use the parallel pipeline; Seek and ReadAt require an
// attached index (WithIndex).
func NewRawReaderAt(ra io.ReaderAt, size int64, opts ...Option) (*Reader, error) {
	cfg := DefaultOptions()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	cfg.raw = true
	cfg.Multistream = false
	if size <= 0 {
		size = readerSize(ra, size)
	}
	z := &Reader{opts: cfg, ra: ra, raSize: size}
	if err := z.resetRaw(io.NewSectionReader(ra, 0, size)); err != nil {
		return nil, err
	}
	z.ra = ra
	z.raSize = size
	if cfg.Index != nil {
		if err := z.SetIndex(cfg.Index); err != nil {
			return nil, err
		}
	}
	return z, nil
}

func (z *Reader) resetRaw(r io.Reader) error {
	z.stopParallel()
	opts := z.opts
	*z = Reader{
		multistream: false,
		opts:        opts,
		raw:         true,
	}
	if opts.Workers != 1 {
		ix := z.newIndex(opts, r)
		if ra, ok := r.(io.ReaderAt); ok {
			if size := sizeOfReader(r); size >= 0 {
				if p, err := newParallelReader(ra, 0, size, opts, ix); err == nil {
					z.parallel = p
					if ix != nil {
						z.index = ix
					}
					return nil
				}
			}
		}
		if sd, hdr, err := newStreamDecoder(r, opts, ix); err == nil {
			z.parallel = &parallelReader{dec: sd.dec, hdr: hdr, ms: false, stream: sd}
			if ix != nil {
				z.index = ix
			}
			return nil
		}
	}
	if rr, ok := r.(flateReader); ok {
		z.r = newPushbackReader(rr)
	} else {
		z.r = newPushbackReader(bufio.NewReader(r))
	}
	z.decompressor = flate.NewReader(z.r)
	return nil
}

// newIndex builds the index-to-capture for KeepIndex when enabled.
func (z *Reader) newIndex(opts Options, r io.Reader) *Index {
	if !opts.KeepIndex {
		return nil
	}
	ws := opts.WindowSize
	if ws <= 0 {
		ws = maxMatchOffset
	}
	spacing := opts.IndexSpacing
	if spacing <= 0 {
		spacing = 1 << 20
	}
	size := sizeOfReader(r)
	if size < 0 {
		size = 0
	}
	return &Index{
		CompressedSize: size,
		Spacing:        spacing,
		WindowSize:     ws,
		SparseWindows:  opts.SparseWindows,
	}
}
