package gzip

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
	// UsedWindow lists the window indices referenced by markers at this
	// checkpoint (in-memory only; used for sparse serialization).
	UsedWindow []uint16
}

// FindPoint returns the greatest point with UncmpOffset <= off.
func (ix *Index) FindPoint(off int64) (*Point, bool) {
	lo, hi := 0, len(ix.Points)
	for lo < hi {
		mid := (lo + hi) / 2
		if ix.Points[mid].UncmpOffset <= off {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return nil, false
	}
	return &ix.Points[lo-1], true
}
