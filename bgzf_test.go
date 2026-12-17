package gzip

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"
)

// writeBGZFBlock writes a single standalone gzip member with a "BC" extra
// subfield. The deflate stream is produced with flate.BestSpeed and flushed so
// the block is self-contained.
func writeBGZFBlock(t testing.TB, buf *bytes.Buffer, payload []byte) {
	t.Helper()
	var def bytes.Buffer
	fw, err := flate.NewWriter(&def, flate.BestSpeed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := fw.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := fw.Close(); err != nil {
		t.Fatal(err)
	}
	// Header: fixed 10 bytes + XLEN(2) + BC subfield (6 bytes) = 18 bytes.
	blockLen := 18 + def.Len() + 8
	var hdr [18]byte
	hdr[0], hdr[1], hdr[2] = gzipID1, gzipID2, gzipDeflate
	hdr[3] = flagExtra
	hdr[8] = 0
	hdr[9] = 255
	binary.LittleEndian.PutUint16(hdr[10:12], 6) // XLEN
	hdr[12], hdr[13] = 'B', 'C'
	binary.LittleEndian.PutUint16(hdr[14:16], 2) // SLEN
	binary.LittleEndian.PutUint16(hdr[16:18], uint16(blockLen-1))
	buf.Write(hdr[:])
	buf.Write(def.Bytes())
	var foot [8]byte
	binary.LittleEndian.PutUint32(foot[0:4], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(foot[4:8], uint32(len(payload)))
	buf.Write(foot[:])
}

func makeBGZF(t testing.TB, payload []byte) []byte {
	t.Helper()
	const blockSize = 60 * 1024
	var buf bytes.Buffer
	for off := 0; off < len(payload); off += blockSize {
		end := off + blockSize
		if end > len(payload) {
			end = len(payload)
		}
		writeBGZFBlock(t, &buf, payload[off:end])
	}
	if len(payload) == 0 {
		writeBGZFBlock(t, &buf, nil)
	}
	return buf.Bytes()
}

func TestParseBGZFBlockSize(t *testing.T) {
	// Valid BC subfield.
	extra := []byte{'B', 'C', 2, 0, 0xff, 0x00}
	if n, ok := parseBGZFBlockSize(extra); !ok || n != 0x00ff+1 {
		t.Fatalf("got (%d, %v), want (%d, true)", n, ok, 0x00ff+1)
	}
	// Multiple subfields, BC second.
	extra2 := []byte{'X', 'Y', 2, 0, 1, 2, 'B', 'C', 2, 0, 0x10, 0x00}
	if n, ok := parseBGZFBlockSize(extra2); !ok || n != 0x0010+1 {
		t.Fatalf("got (%d, %v), want (%d, true)", n, ok, 0x0010+1)
	}
	// No BC.
	if _, ok := parseBGZFBlockSize([]byte{'X', 'Y', 2, 0, 1, 2}); ok {
		t.Fatalf("expected false for non-BC extra")
	}
	// Bad SLEN.
	if _, ok := parseBGZFBlockSize([]byte{'B', 'C', 9, 0, 1}); ok {
		t.Fatalf("expected false for truncated SLEN")
	}
	// Empty.
	if _, ok := parseBGZFBlockSize(nil); ok {
		t.Fatalf("expected false for nil extra")
	}
}

func TestBGZFDecodeMatchesSequential(t *testing.T) {
	payload := makePayload(21, 300*1024)
	comp := makeBGZF(t, payload)
	for _, workers := range []int{1, 4} {
		r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(workers), WithChunkSize(4<<10))
		if err != nil {
			t.Fatalf("workers=%d: %v", workers, err)
		}
		got, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatalf("workers=%d: %v", workers, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("workers=%d: output mismatch (got %d, want %d)", workers, len(got), len(payload))
		}
	}
}

func TestBGZFIndexBuild(t *testing.T) {
	payload := makePayload(22, 300*1024)
	comp := makeBGZF(t, payload)
	ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	if ix.UncompressedSize != int64(len(payload)) {
		t.Fatalf("uncompressed size %d != %d", ix.UncompressedSize, len(payload))
	}
	if ix.PointCount() < 2 {
		t.Fatalf("expected multiple BGZF block points, got %d", ix.PointCount())
	}
	for i, pt := range ix.Points {
		if pt.Window != nil {
			t.Fatalf("BGZF point %d has a window, want windowless", i)
		}
	}
	r, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(ix), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{0, 1, 60 * 1024, 150 * 1024, int64(len(payload)) - 100} {
		n := 1000
		if off+int64(n) > int64(len(payload)) {
			n = len(payload) - int(off)
		}
		got := make([]byte, n)
		nr, err := r.ReadAt(got, off)
		if err != nil && err != io.EOF {
			t.Fatalf("off=%d: %v", off, err)
		}
		if nr != n || !bytes.Equal(got, payload[off:off+int64(n)]) {
			t.Fatalf("off=%d: mismatch", off)
		}
	}
}

func TestBGZFInvalidBSIZE(t *testing.T) {
	payload := makePayload(23, 100*1024)
	comp := makeBGZF(t, payload)
	// Corrupt the BSIZE field of the first block (header offset 16..18).
	bad := append([]byte(nil), comp...)
	binary.LittleEndian.PutUint16(bad[16:18], uint16(len(bad)-1))
	if _, err := BuildIndex(bytes.NewReader(bad), int64(len(bad))); err == nil {
		t.Fatalf("expected error for corrupt BSIZE")
	}
	r, err := NewReaderWithOptions(bytes.NewReader(bad), WithWorkers(2), WithChunkSize(4<<10))
	if err == nil {
		_, rerr := io.ReadAll(r)
		r.Close()
		if rerr == nil {
			t.Fatalf("expected decode error for corrupt BSIZE")
		}
		if !errors.Is(rerr, ErrCorrupt) && !errors.Is(rerr, ErrHeader) {
			t.Fatalf("got error %v, want ErrCorrupt or ErrHeader", rerr)
		}
	}
}
