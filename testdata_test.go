package gzip

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"testing"
)

func decompressAll(t *testing.T, comp []byte) []byte {
	t.Helper()
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// buildStoredGzipFixture builds a gzip member composed of 128 stored deflate
// blocks of 32768 bytes each (4 MiB total), alternating pseudo-random bytes
// and repetitive ASCII text. It also returns the uncompressed payload.
func buildStoredGzipFixture() ([]byte, []byte) {
	const blockSize = 32768
	const blocks = 128
	payload := make([]byte, 0, blockSize*blocks)
	var state uint32 = 42
	for i := 0; i < blocks; i++ {
		if i%2 == 0 {
			for j := 0; j < blockSize; j++ {
				state = state*1664525 + 1013904223
				payload = append(payload, byte(state>>24))
			}
		} else {
			for j := 0; j < blockSize; j++ {
				payload = append(payload, byte('a'+j%26))
			}
		}
	}
	var out bytes.Buffer
	// Fixed gzip header: no optional fields, mtime 0, OS 255.
	out.Write([]byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255})
	off := 0
	for i := 0; i < blocks; i++ {
		chunk := payload[off : off+blockSize]
		final := byte(0)
		if i == blocks-1 {
			final = 1
		}
		// Stored block: 3 header bits (BFINAL, BTYPE=00), padded to a byte.
		out.WriteByte(final)
		var lens [4]byte
		binary.LittleEndian.PutUint16(lens[0:2], uint16(blockSize))
		binary.LittleEndian.PutUint16(lens[2:4], ^uint16(blockSize))
		out.Write(lens[:])
		out.Write(chunk)
		off += blockSize
	}
	var foot [8]byte
	binary.LittleEndian.PutUint32(foot[0:4], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(foot[4:8], uint32(len(payload)))
	out.Write(foot[:])
	return out.Bytes(), payload
}

// buildGZIDXFixture builds a GZIDX v1 index for the stored-block fixture:
// spacing 1 MiB, window 32 KiB, checkpoints at 0, 1 MiB and 2 MiB. Point 0
// has no window; interior points carry the preceding 32 KiB of output.
func buildGZIDXFixture(payload []byte, compressedSize int) []byte {
	const (
		spacing    = 1 << 20
		windowSize = 32768
		deflateOff = 10
		storedSize = 32768 + 5 // block header bytes + data
	)
	var buf bytes.Buffer
	hdr := make([]byte, 35)
	copy(hdr[0:5], []byte("GZIDX"))
	hdr[5] = 1
	binary.LittleEndian.PutUint64(hdr[7:15], uint64(compressedSize))
	binary.LittleEndian.PutUint64(hdr[15:23], uint64(len(payload)))
	binary.LittleEndian.PutUint32(hdr[23:27], spacing)
	binary.LittleEndian.PutUint32(hdr[27:31], windowSize)
	binary.LittleEndian.PutUint32(hdr[31:35], 3)
	buf.Write(hdr)
	offsets := []int64{0, spacing, 2 * spacing}
	pt := make([]byte, 18)
	for i, unc := range offsets {
		block := unc / 32768
		binary.LittleEndian.PutUint64(pt[0:8], uint64(deflateOff+block*storedSize))
		binary.LittleEndian.PutUint64(pt[8:16], uint64(unc))
		pt[16] = 0
		if i == 0 {
			pt[17] = 0
		} else {
			pt[17] = 1
		}
		buf.Write(pt)
	}
	for _, unc := range offsets[1:] {
		buf.Write(payload[unc-windowSize : unc])
	}
	return buf.Bytes()
}

func TestIndexedGzipFixtureCompat(t *testing.T) {
	// Generate a GZIDX v1 fixture in memory; nothing binary is checked in.
	gzData, payload := buildStoredGzipFixture()
	ixData := buildGZIDXFixture(payload, len(gzData))
	ix, err := ReadIndexBytes(ixData)
	if err != nil {
		t.Fatalf("parse fixture index: %v", err)
	}
	if ix.PointCount() < 3 {
		t.Fatalf("fixture index has %d points, want >= 3", ix.PointCount())
	}
	if ix.CompressedSize != int64(len(gzData)) {
		t.Fatalf("compressed size %d != %d", ix.CompressedSize, len(gzData))
	}
	// Random-access reads through the imported index match full decompression.
	ref := decompressAll(t, gzData)
	if !bytes.Equal(ref, payload) {
		t.Fatal("full decompression mismatch")
	}
	if ix.UncompressedSize != int64(len(ref)) {
		t.Fatalf("uncompressed size %d != %d", ix.UncompressedSize, len(ref))
	}
	r, err := NewReaderAt(bytes.NewReader(gzData), int64(len(gzData)), WithIndex(ix), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{0, 1, 32767, 32768, 1 << 20, int64(len(ref)) - 100} {
		if off >= int64(len(ref)) {
			continue
		}
		n := min(5000, len(ref)-int(off))
		got := make([]byte, n)
		nr, err := r.ReadAt(got, off)
		if err != nil && err != io.EOF {
			t.Fatalf("off=%d: %v", off, err)
		}
		if nr != n || !bytes.Equal(got, ref[off:off+int64(n)]) {
			t.Fatalf("off=%d: mismatch", off)
		}
	}
	// Writing the parsed index back reproduces the first 35-byte header and
	// the point table byte-for-byte (windows are canonically formatted).
	gotBytes, err := ix.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBytes[:35+18*len(ix.Points)], ixData[:35+18*len(ix.Points)]) {
		t.Fatalf("index header/point table differs from fixture")
	}
}

// parallelOf returns z's parallel decoder, or nil on another decode path.
func parallelOf(z *Reader) *parallelReader {
	p, _ := z.dec.(*parallelReader)
	return p
}
