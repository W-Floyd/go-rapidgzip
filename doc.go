// Package gzip implements reading of gzip-format (RFC 1952) compressed files,
// with parallel decompression and indexed random access.
//
// It is a drop-in replacement for the standard library's [compress/gzip]
// reader: [NewReader], [Reader], [Header], [ErrHeader] and [ErrChecksum]
// have the same signatures and behavior. Parallel decompression is enabled
// by default for [NewReader]; use [NewReaderWithOptions] to tune it.
//
// Compression is not implemented. ParseBlocks and EmitBlock take a DEFLATE
// stream apart into blocks and tokens and write it back bit for bit.
package gzip
