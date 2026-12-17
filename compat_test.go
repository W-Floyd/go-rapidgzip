package gzip

import (
	stdgzip "compress/gzip"
	"io"
)

// Compile-time checks that our reader is a drop-in replacement for the
// standard library gzip reader's core interfaces and constructor.
var (
	_ io.Reader   = (*Reader)(nil)
	_ io.Closer   = (*Reader)(nil)
	_ io.WriterTo = (*Reader)(nil)
	_ io.ReaderAt = (*Reader)(nil)
	_ io.Seeker   = (*Reader)(nil)

	_ func(io.Reader) (*Reader, error)         = NewReader
	_ func(io.Reader) (*stdgzip.Reader, error) = stdgzip.NewReader // signature parity anchor
)
