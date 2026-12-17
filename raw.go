package gzip

import "io"

// NewRawReader creates a Reader that decodes a bare DEFLATE (RFC 1951)
// stream, without gzip framing. The header is empty, checksum verification
// is disabled, and any bytes after the final block are ignored.
//
// It is the caller's responsibility to call Reader.Close when done.
func NewRawReader(r io.Reader, opts ...Option) (*Reader, error) {
	cfg, err := rawOptions(opts)
	if err != nil {
		return nil, err
	}
	z := &Reader{opts: cfg}
	if err := z.open(r, nil); err != nil {
		return nil, err
	}
	return z, nil
}

// NewRawReaderAt creates a Reader over a random-access bare DEFLATE stream.
// Sequential Reads use the parallel pipeline; Seek and ReadAt require an
// attached index (WithIndex).
func NewRawReaderAt(ra io.ReaderAt, size int64, opts ...Option) (*Reader, error) {
	cfg, err := rawOptions(opts)
	if err != nil {
		return nil, err
	}
	return newReaderAt(ra, size, cfg)
}

func rawOptions(opts []Option) (options, error) {
	cfg, err := newOptions(opts)
	cfg.raw = true
	cfg.Multistream = false
	return cfg, err
}
