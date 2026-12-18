package gzip

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
)

const (
	gzidxMagic             = "GZIDX"
	gzidxVersion           = 1
	gzidxHeaderSize        = 5 + 1 + 1 + 8 + 8 + 4 + 4 + 4 // 35
	gzidxPointSizeV1       = 8 + 8 + 1 + 1                 // 18
	gzidxPointSizeV0       = 8 + 8 + 1                     // 17
	gzidxFlagSparseWindows = 1 << 0                        // header byte 6: sparse/compressed windows with length prefixes
	minWindowSize          = 32768
	maxIndexPoints         = 1 << 28
)

// Clone returns a deep copy of the index.
func (ix *Index) Clone() *Index {
	if ix == nil {
		return nil
	}
	c := *ix
	c.Points = make([]Point, len(ix.Points))
	for i, p := range ix.Points {
		c.Points[i] = p
		if p.Window != nil {
			c.Points[i].Window = slices.Clone(p.Window)
		}
		if p.UsedWindow != nil {
			c.Points[i].UsedWindow = slices.Clone(p.UsedWindow)
		}
	}
	return &c
}

// PointCount returns the number of checkpoints.
func (ix *Index) PointCount() int {
	if ix == nil {
		return 0
	}
	return len(ix.Points)
}

// Validate checks the index's internal consistency and, when the supplied
// sizes are non-zero, that the index matches the file. Zero sizes mean
// "unknown" and skip the corresponding comparison.
func (ix *Index) Validate(compressedSize, uncompressedSize int64) error {
	if ix == nil {
		return ErrNoIndex
	}
	if ix.WindowSize < minWindowSize {
		return fmt.Errorf("%w: window size %d < %d", ErrIndexCorrupt, ix.WindowSize, minWindowSize)
	}
	if ix.Spacing < ix.WindowSize {
		return fmt.Errorf("%w: spacing %d < window size %d", ErrIndexCorrupt, ix.Spacing, ix.WindowSize)
	}
	if compressedSize != 0 && ix.CompressedSize != 0 && ix.CompressedSize != compressedSize {
		return fmt.Errorf("%w: compressed size %d != %d", ErrIndexMismatch, ix.CompressedSize, compressedSize)
	}
	if uncompressedSize != 0 && ix.UncompressedSize != 0 && ix.UncompressedSize != uncompressedSize {
		return fmt.Errorf("%w: uncompressed size %d != %d", ErrIndexMismatch, ix.UncompressedSize, uncompressedSize)
	}
	var prevCmp, prevUncmp int64 = -1, -1
	for i := range ix.Points {
		p := &ix.Points[i]
		if p.Bits > 7 {
			return fmt.Errorf("%w: point %d has %d bits", ErrIndexCorrupt, i, p.Bits)
		}
		if p.CmpOffset < 0 || p.UncmpOffset < 0 {
			return fmt.Errorf("%w: point %d has negative offset", ErrIndexCorrupt, i)
		}
		if p.CmpOffset < prevCmp || p.UncmpOffset < prevUncmp {
			return fmt.Errorf("%w: points %d and %d are not sorted", ErrIndexCorrupt, i-1, i)
		}
		if p.Window != nil && len(p.Window) != ix.WindowSize {
			return fmt.Errorf("%w: point %d window length %d != %d", ErrIndexCorrupt, i, len(p.Window), ix.WindowSize)
		}
		prevCmp, prevUncmp = p.CmpOffset, p.UncmpOffset
	}
	return nil
}

// WriteTo serializes the index in GZIDX version 1 format.
func (ix *Index) WriteTo(w io.Writer) (int64, error) {
	if ix == nil {
		return 0, ErrNoIndex
	}
	if err := ix.Validate(0, 0); err != nil {
		return 0, err
	}
	if len(ix.Points) > maxIndexPoints {
		return 0, fmt.Errorf("%w: too many points", ErrIndexCorrupt)
	}
	var buf [gzidxHeaderSize]byte
	copy(buf[0:5], gzidxMagic)
	buf[5] = gzidxVersion
	buf[6] = 0
	if ix.SparseWindows {
		buf[6] = gzidxFlagSparseWindows
	}
	le.PutUint64(buf[7:15], uint64(ix.CompressedSize))
	le.PutUint64(buf[15:23], uint64(ix.UncompressedSize))
	le.PutUint32(buf[23:27], uint32(ix.Spacing))
	le.PutUint32(buf[27:31], uint32(ix.WindowSize))
	le.PutUint32(buf[31:35], uint32(len(ix.Points)))
	var total int64
	n, err := w.Write(buf[:])
	total += int64(n)
	if err != nil {
		return total, err
	}
	// Point table.
	pt := make([]byte, gzidxPointSizeV1)
	for i := range ix.Points {
		p := &ix.Points[i]
		le.PutUint64(pt[0:8], uint64(p.CmpOffset))
		le.PutUint64(pt[8:16], uint64(p.UncmpOffset))
		pt[16] = p.Bits
		if p.Window != nil {
			pt[17] = 1
		} else {
			pt[17] = 0
		}
		n, err := w.Write(pt)
		total += int64(n)
		if err != nil {
			return total, err
		}
	}
	// Windows in point order.
	for i := range ix.Points {
		p := &ix.Points[i]
		if p.Window == nil {
			continue
		}
		if ix.SparseWindows {
			// Sparse when smaller, else raw: never an encoder's output, which a
			// Go release may change. A raw window that would read back as an
			// encoded one goes sparse, with every index.
			dense := denseWindow(p.Window, ix.WindowSize)
			enc, raw := dense, true
			if p.UsedWindow != nil {
				if sp := sparseWindowFromUsed(dense, p.UsedWindow); len(sp) < len(enc) {
					enc, raw = sp, false
				}
			}
			if raw && encodedMagic(enc) {
				all := make([]uint16, len(dense))
				for i := range all {
					all[i] = uint16(i)
				}
				enc = sparseWindowFromUsed(dense, all)
			}
			var lb [4]byte
			le.PutUint32(lb[:], uint32(len(enc)))
			n, err := w.Write(lb[:])
			total += int64(n)
			if err != nil {
				return total, err
			}
			n, err = w.Write(enc)
			total += int64(n)
			if err != nil {
				return total, err
			}
			continue
		}
		if len(p.Window) == ix.WindowSize {
			n, err := w.Write(p.Window)
			total += int64(n)
			if err != nil {
				return total, err
			}
			continue
		}
		// Short windows are zero-padded at the front, matching how a
		// window shorter than the member's start is represented.
		pad := make([]byte, ix.WindowSize)
		copy(pad[ix.WindowSize-len(p.Window):], p.Window)
		n, err := w.Write(pad)
		total += int64(n)
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// Bytes returns the GZIDX v1 serialization of the index.
func (ix *Index) Bytes() ([]byte, error) {
	var b bytes.Buffer
	if _, err := ix.WriteTo(&b); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// WriteFile atomically writes the index to path.
func (ix *Index) WriteFile(path string) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".gzidx-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()
	if _, err := ix.WriteTo(tmp); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// ReadIndex parses a GZIDX index (versions 0 and 1) from r.
func ReadIndex(r io.Reader) (*Index, error) {
	var hdr [gzidxHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
	}
	ix, npoints, pointSize, err := parseIndexHeader(hdr)
	if err != nil {
		return nil, err
	}
	pt := make([]byte, npoints*pointSize)
	if _, err := io.ReadFull(r, pt); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
	}
	hasWindow, err := parseIndexPoints(ix, pt, npoints, pointSize)
	if err != nil {
		return nil, err
	}
	for i := range ix.Points {
		if !hasWindow[i] {
			continue
		}
		if ix.SparseWindows {
			var lb [4]byte
			if _, err := io.ReadFull(r, lb[:]); err != nil {
				return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
			}
			n := int(le.Uint32(lb[:]))
			if n < 0 || n > max(ix.WindowSize+16, sparseHeaderSize+3*ix.WindowSize) {
				return nil, fmt.Errorf("%w: invalid encoded window length %d", ErrIndexCorrupt, n)
			}
			enc := make([]byte, n)
			if _, err := io.ReadFull(r, enc); err != nil {
				return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
			}
			var derr error
			if ix.Points[i].Window, ix.Points[i].UsedWindow, derr = decodeStoredWindow(enc, ix.WindowSize); derr != nil {
				return nil, derr
			}
			continue
		}
		// Dense windows are raw plain text, whatever their first bytes look like.
		w := make([]byte, ix.WindowSize)
		if _, err := io.ReadFull(r, w); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrIndexCorrupt, err)
		}
		ix.Points[i].Window = w
	}
	if err := ix.Validate(0, 0); err != nil {
		return nil, err
	}
	return ix, nil
}

// ReadIndexBytes parses a GZIDX index from b.
func ReadIndexBytes(b []byte) (*Index, error) {
	return ReadIndex(bytes.NewReader(b))
}

// ReadIndexFile loads a GZIDX index file.
func ReadIndexFile(path string) (*Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ReadIndex(f)
}

var _ = binary.LittleEndian

// parseIndexHeader reads a GZIDX header: the index without points, their count, and the
// size of each in the point table that follows.
func parseIndexHeader(hdr [gzidxHeaderSize]byte) (*Index, int, int, error) {
	if string(hdr[0:5]) != gzidxMagic {
		return nil, 0, 0, fmt.Errorf("%w: bad magic", ErrIndexCorrupt)
	}
	version := hdr[5]
	if version > gzidxVersion {
		return nil, 0, 0, fmt.Errorf("%w: %d", ErrUnsupportedIndexVersion, version)
	}
	flags := hdr[6]
	if flags&^gzidxFlagSparseWindows != 0 {
		return nil, 0, 0, fmt.Errorf("%w: unsupported flags 0x%x", ErrIndexCorrupt, flags)
	}
	ix := &Index{
		CompressedSize:   int64(le.Uint64(hdr[7:15])),
		UncompressedSize: int64(le.Uint64(hdr[15:23])),
		Spacing:          int(le.Uint32(hdr[23:27])),
		WindowSize:       int(le.Uint32(hdr[27:31])),
		SparseWindows:    flags&gzidxFlagSparseWindows != 0,
	}
	npoints := le.Uint32(hdr[31:35])
	if npoints > maxIndexPoints {
		return nil, 0, 0, fmt.Errorf("%w: too many points %d", ErrIndexCorrupt, npoints)
	}
	if ix.WindowSize < minWindowSize || ix.Spacing < ix.WindowSize {
		return nil, 0, 0, fmt.Errorf("%w: invalid spacing/window %d/%d", ErrIndexCorrupt, ix.Spacing, ix.WindowSize)
	}
	pointSize := gzidxPointSizeV0
	if version >= 1 {
		pointSize = gzidxPointSizeV1
	}
	return ix, int(npoints), pointSize, nil
}

// parseIndexPoints fills ix.Points from the point table pt, windows nil, and reports
// which have a window stored.
func parseIndexPoints(ix *Index, pt []byte, npoints, pointSize int) ([]bool, error) {
	ix.Points = make([]Point, npoints)
	hasWindow := make([]bool, npoints)
	for i := 0; i < npoints; i++ {
		off := i * pointSize
		p := &ix.Points[i]
		p.CmpOffset = int64(le.Uint64(pt[off : off+8]))
		p.UncmpOffset = int64(le.Uint64(pt[off+8 : off+16]))
		p.Bits = pt[off+16]
		if p.Bits > 7 {
			return nil, fmt.Errorf("%w: point %d bits %d", ErrIndexCorrupt, i, p.Bits)
		}
		if pointSize == gzidxPointSizeV1 {
			f := pt[off+17]
			if f > 1 {
				return nil, fmt.Errorf("%w: point %d data flag %d", ErrIndexCorrupt, i, f)
			}
			hasWindow[i] = f == 1
		} else {
			hasWindow[i] = i != 0
		}
	}
	return hasWindow, nil
}
