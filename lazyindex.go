package gzip

import (
	"fmt"
	"io"
)

// LazyIndex is a GZIDX index read in place: its header and points at once,
// a point's window only when asked. An index of many points need not be held
// whole, nor cloned whole by each Reader given it: 10,000 dense windows are
// 320 MiB.
type LazyIndex struct {
	Index // the header and points, every Window nil
	ra    io.ReaderAt
	at    []int64 // where point i's stored window starts, -1 for none
	n     []int   // its stored length
}

// OpenIndex reads the header and points of the GZIDX index of size bytes at
// ra, and where each window is.
func OpenIndex(ra io.ReaderAt, size int64) (*LazyIndex, error) {
	var hdr [gzidxHeaderSize]byte
	if err := readFullAt(ra, hdr[:], 0); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
	}
	ix, npoints, pointSize, err := parseIndexHeader(hdr)
	if err != nil {
		return nil, err
	}
	off := int64(gzidxHeaderSize) + int64(npoints)*int64(pointSize)
	if off > size {
		return nil, fmt.Errorf("%w: %d points in %d bytes", ErrIndexCorrupt, npoints, size)
	}
	pt := make([]byte, int(off)-gzidxHeaderSize)
	if err := readFullAt(ra, pt, gzidxHeaderSize); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
	}
	hasWindow, err := parseIndexPoints(ix, pt, npoints, pointSize)
	if err != nil {
		return nil, err
	}
	l := &LazyIndex{Index: *ix, ra: ra, at: make([]int64, npoints), n: make([]int, npoints)}
	for i := range l.at {
		l.at[i] = -1
		if !hasWindow[i] {
			continue
		}
		n := ix.WindowSize
		if ix.SparseWindows {
			var lb [4]byte
			if err := readFullAt(ra, lb[:], off); err != nil {
				return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
			}
			n = int(le.Uint32(lb[:]))
			if n < 0 || n > max(ix.WindowSize+16, sparseHeaderSize+3*ix.WindowSize) {
				return nil, fmt.Errorf("%w: invalid encoded window length %d", ErrIndexCorrupt, n)
			}
			off += 4
		}
		l.at[i], l.n[i] = off, n
		off += int64(n)
	}
	if off != size {
		return nil, fmt.Errorf("%w: %d bytes, want %d", ErrIndexCorrupt, size, off)
	}
	if err := l.Index.Validate(0, 0); err != nil {
		return nil, err
	}
	return l, nil
}

// At is the same index read from ra, another handle on the same bytes: the
// header and points parsed once serve readers of their own.
func (l *LazyIndex) At(ra io.ReaderAt) *LazyIndex {
	c := *l
	c.ra = ra
	return &c
}

// Point returns point i with its window, and its window usage if stored.
func (l *LazyIndex) Point(i int) (Point, error) {
	if i < 0 || i >= len(l.Points) {
		return Point{}, fmt.Errorf("%w: point index %d out of range", ErrIndexCorrupt, i)
	}
	p := l.Points[i]
	if l.at[i] < 0 {
		return p, nil
	}
	enc := make([]byte, l.n[i])
	if err := readFullAt(l.ra, enc, l.at[i]); err != nil {
		return Point{}, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
	}
	if !l.SparseWindows { // dense: raw, whatever its first bytes
		p.Window = enc
		return p, nil
	}
	var err error
	p.Window, p.UsedWindow, err = decodeStoredWindow(enc, l.WindowSize)
	return p, err
}

// Slice is an Index of points i through j, with their windows: a Reader given
// it (WithIndex) reads from point i on, decoding from the point before each
// read and from j to the end.
func (l *LazyIndex) Slice(i, j int) (*Index, error) {
	j = min(j, len(l.Points)-1)
	if i < 0 || i > j {
		return nil, fmt.Errorf("%w: points [%d, %d] out of range", ErrIndexCorrupt, i, j)
	}
	ix := l.Index
	ix.Points = make([]Point, 0, j-i+1)
	for k := i; k <= j; k++ {
		p, err := l.Point(k)
		if err != nil {
			return nil, err
		}
		ix.Points = append(ix.Points, p)
	}
	return &ix, nil
}
