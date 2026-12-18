package gzip

import "slices"

// Index is a set of seek checkpoints into a gzip file, compatible with the
// GZIDX v1 format written by indexed_gzip and rapidgzip.
type Index struct {
	CompressedSize   int64
	UncompressedSize int64
	Spacing          int
	WindowSize       int
	Points           []Point
	// SparseWindows, when true, serializes windows compressed/sparse.
	SparseWindows bool
}

// Point is one seek checkpoint.
type Point struct {
	CmpOffset   int64  // byte offset of the checkpoint in the compressed file
	UncmpOffset int64  // byte offset in the uncompressed stream
	Bits        uint8  // 0-7 bits to prime from the preceding byte
	Window      []byte // preceding WindowSize uncompressed bytes, or nil
	// UsedWindow lists the window indices a decode from this point reads,
	// for sparse serialization: nil until computed (fillUsage) or read from a
	// sparse window.
	UsedWindow []uint16
}

// FindPoint returns the greatest point with UncmpOffset <= off.
func (ix *Index) FindPoint(off int64) (*Point, bool) {
	i := ix.findPoint(off)
	if i < 0 {
		return nil, false
	}
	return &ix.Points[i], true
}

// findPoint returns the index of the greatest point with UncmpOffset <= off,
// or -1.
func (ix *Index) findPoint(off int64) int {
	i, _ := slices.BinarySearchFunc(ix.Points, off, func(p Point, off int64) int {
		if p.UncmpOffset <= off {
			return -1
		}
		return 1
	})
	return i - 1
}
