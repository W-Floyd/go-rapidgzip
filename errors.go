package gzip

import "errors"

var (
	// ErrCorrupt is returned when the compressed stream is malformed. The
	// underlying compress/flate error is usually returned directly instead;
	// ErrCorrupt exists for callers using errors.Is on our own errors.
	ErrCorrupt = errors.New("gzip: corrupt input")
	// ErrIndexCorrupt reports a malformed, truncated, or internally
	// inconsistent index.
	ErrIndexCorrupt = errors.New("gzip: corrupt index")
	// ErrUnsupportedIndexVersion reports an index file whose version is newer
	// than the GZIDX version supported by this package.
	ErrUnsupportedIndexVersion = errors.New("gzip: unsupported index version")
	// ErrIndexMismatch reports an index built for a different compressed or
	// uncompressed file size.
	ErrIndexMismatch = errors.New("gzip: index does not match file")
	// ErrNoIndex reports an operation that needs an index but none is set.
	ErrNoIndex = errors.New("gzip: no index")
	// ErrNotSeekable reports Seek/ReadAt on a reader without random access.
	ErrNotSeekable = errors.New("gzip: source is not seekable")
	// ErrTooLarge reports a decoded chunk that exceeded its size guard.
	ErrTooLarge = errors.New("gzip: decompressed chunk exceeds size limit")
	// ErrClosed reports a Read, ReadBuffer or Seek after Close.
	ErrClosed = errors.New("gzip: reader closed")
	// ErrInvalidOptions reports invalid option values.
	ErrInvalidOptions = errors.New("gzip: invalid options")
)
