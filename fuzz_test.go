package gzip

import (
	"bytes"
	"compress/flate"
	stdgzip "compress/gzip"
	"encoding/binary"
	"hash/crc32"
	"io"
	"testing"
)

// gzipWithAllHeaderFlags builds a gzip member carrying Extra, Name, Comment
// and FHCRC fields along with the given payload.
func gzipWithAllHeaderFlags(t testing.TB, payload []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	hdr := []byte{0x1f, 0x8b, 8, flagExtra | flagName | flagComment | flagHdrCrc, 0, 0, 0, 0, 0, 255}
	hdr = append(hdr, 0x04, 0x00, 'B', 'C', 0x02, 0x00)
	hdr = append(hdr, []byte("name.txt")...)
	hdr = append(hdr, 0)
	hdr = append(hdr, []byte("a comment")...)
	hdr = append(hdr, 0)
	var fh [2]byte
	binary.LittleEndian.PutUint16(fh[:], uint16(crc32.ChecksumIEEE(hdr)))
	hdr = append(hdr, fh[:]...)
	out.Write(hdr)
	fw, err := flate.NewWriter(&out, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := fw.Close(); err != nil {
		t.Fatal(err)
	}
	var foot [8]byte
	binary.LittleEndian.PutUint32(foot[0:4], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(foot[4:8], uint32(len(payload)))
	out.Write(foot[:])
	return out.Bytes()
}

// rawDeflate wraps a raw deflate stream with a gzip header and trailer.
func rawDeflateGzip(t testing.TB, payload []byte, level int) []byte {
	t.Helper()
	var def bytes.Buffer
	fw, err := flate.NewWriter(&def, level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := fw.Close(); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	out.Write([]byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255})
	out.Write(def.Bytes())
	var foot [8]byte
	binary.LittleEndian.PutUint32(foot[0:4], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(foot[4:8], uint32(len(payload)))
	out.Write(foot[:])
	return out.Bytes()
}

// FuzzReaderDecode checks that decoding arbitrary bytes never panics and that
// when decoding succeeds with the standard library it produces the same bytes.
//
// Seeds are generated in code below; no corpus files are checked in.
// For longer nightly runs use: go test -fuzz=FuzzReaderDecode -fuzztime=10m ./...
// Review focus: no panics; stdlib/ours output parity when both succeed.
func FuzzReaderDecode(f *testing.F) {
	payload := makePayload(5, 20000)
	var buf bytes.Buffer
	w, _ := stdgzip.NewWriterLevel(&buf, stdgzip.DefaultCompression)
	w.Write(payload)
	w.Close()
	f.Add(buf.Bytes())
	f.Add([]byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255})
	f.Add([]byte("not gzip"))
	f.Add(gz(f, nil, stdgzip.DefaultCompression))
	f.Add(gzipWithAllHeaderFlags(f, []byte("header flags payload")))
	// Reserved FLG bit (0x40): compress/gzip accepts it.
	f.Add([]byte("\x1f\x8b\bA000000\x030\x00\x00\x00\x00\x00\x00\x00\x00"))
	f.Add(append(append([]byte{}, gz(f, []byte("member one "), stdgzip.DefaultCompression)...), gz(f, []byte("member two"), stdgzip.DefaultCompression)...))
	f.Add(append(gz(f, []byte("trailing zeros"), stdgzip.DefaultCompression), 0, 0, 0, 0))
	f.Add(rawDeflateGzip(f, makePayload(7, 50000), flate.NoCompression))
	f.Add(rawDeflateGzip(f, makePayload(7, 50000), flate.HuffmanOnly))
	f.Add(rawDeflateGzip(f, makePayload(7, 50000), flate.DefaultCompression))
	full := gz(f, makePayload(9, 100000), stdgzip.DefaultCompression)
	for _, cut := range []int{0, 5, 10, len(full) / 2, len(full) - 8, len(full) - 1} {
		if cut >= 0 && cut < len(full) {
			f.Add(full[:cut])
		}
	}
	badCRC := append([]byte{}, full...)
	badCRC[len(badCRC)-8] ^= 1
	f.Add(badCRC)
	badSize := append([]byte{}, full...)
	badSize[len(badSize)-1] ^= 1
	f.Add(badSize)
	f.Add(gz(f, bytes.Repeat([]byte("compressible "), 70000), stdgzip.BestCompression))

	f.Fuzz(func(t *testing.T, data []byte) {
		std, stdErr := func() ([]byte, error) {
			r, err := stdgzip.NewReader(bytes.NewReader(data))
			if err != nil {
				return nil, err
			}
			defer r.Close()
			return io.ReadAll(r)
		}()
		decode := func(opts ...Option) ([]byte, error) {
			r, err := NewReaderWithOptions(bytes.NewReader(data), append(opts, WithChunkSize(64<<10))...)
			if err != nil {
				return nil, err
			}
			defer r.Close()
			return io.ReadAll(r)
		}
		ours, ourErr := decode(WithWorkers(2))
		// The unchecked loops must match the checked ones on any input.
		for _, w := range []int{1, 2} {
			want, wantErr := decode(WithWorkers(w))
			got, gotErr := decode(WithWorkers(w), WithUnsafeDecode(true))
			if !bytes.Equal(got, want) || (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("w%d unchecked: %d bytes, err %v; checked: %d bytes, err %v", w, len(got), gotErr, len(want), wantErr)
			}
		}
		if stdErr == nil {
			if ourErr != nil {
				t.Fatalf("stdlib decoded %d bytes, ours failed: %v", len(std), ourErr)
			}
			if !bytes.Equal(std, ours) {
				t.Fatalf("output mismatch: std %d bytes, ours %d bytes", len(std), len(ours))
			}
		}
		if stdErr != nil && ourErr == nil && len(ours) > 0 {
			// Ours succeeded where stdlib failed: acceptable only if the
			// stdlib failure was a checksum/header difference? Be strict:
			// report so divergences are visible during fuzzing.
			t.Logf("ours succeeded (%d bytes) while stdlib failed: %v", len(ours), stdErr)
		}
	})
}

// FuzzIndexBytes checks index parsing never panics and round-trips valid
// serialized indexes.
//
// Seeds are generated in code below; no corpus files are checked in.
// For longer nightly runs use: go test -fuzz=FuzzIndexBytes -fuzztime=5m ./...
func FuzzIndexBytes(f *testing.F) {
	ix := &Index{
		CompressedSize:   100,
		UncompressedSize: 200,
		Spacing:          65536,
		WindowSize:       32768,
		Points: []Point{
			{CmpOffset: 10, UncmpOffset: 0},
			{CmpOffset: 50, UncmpOffset: 65536, Bits: 3, Window: bytes.Repeat([]byte{7}, 32768)},
		},
	}
	b, err := ix.Bytes()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Add([]byte("GZIDX\x01\x00"))
	// v0 index (no header flags, 17-byte points, dense windows).
	v0 := &Index{CompressedSize: 50, UncompressedSize: 100, Spacing: 32768, WindowSize: 32768,
		Points: []Point{{CmpOffset: 5, UncmpOffset: 0}, {CmpOffset: 40, UncmpOffset: 32768, Window: bytes.Repeat([]byte{3}, 32768)}}}
	v0b, err := v0.Bytes()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(v0b)
	v1 := &Index{CompressedSize: 100, UncompressedSize: 200, Spacing: 65536, WindowSize: 32768,
		Points: []Point{{CmpOffset: 10, UncmpOffset: 0}, {CmpOffset: 50, UncmpOffset: 65536, Bits: 3, Window: bytes.Repeat([]byte{7}, 32768)}}}
	v1b, err := v1.Bytes()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(v1b)
	// Corruptions: magic, truncated header, version, unsorted points, bits=8,
	// data flag 2, truncated window.
	badMagic := append([]byte("XXXXX"), v1b[5:]...)
	f.Add(badMagic)
	f.Add(v1b[:10])
	badVer := append([]byte{}, v1b...)
	badVer[5] = 2
	f.Add(badVer)
	badFlag := append([]byte{}, v1b...)
	badFlag[6] = 2
	f.Add(badFlag)
	badBits := append([]byte{}, v1b...)
	badBits[35+17] = 8
	f.Add(badBits)
	unsorted := &Index{CompressedSize: 100, UncompressedSize: 200, Spacing: 32768, WindowSize: 32768,
		Points: []Point{{CmpOffset: 50, UncmpOffset: 65536}, {CmpOffset: 10, UncmpOffset: 0}}}
	if ub, err := unsorted.Bytes(); err == nil {
		f.Add(ub)
	}
	f.Add(v1b[:len(v1b)-1])
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := ReadIndexBytes(data)
		if err != nil {
			return
		}
		if err := got.Validate(0, 0); err != nil {
			t.Fatalf("parsed index failed validation: %v", err)
		}
		out, err := got.Bytes()
		if err != nil {
			t.Fatalf("re-encode: %v", err)
		}
		again, err := ReadIndexBytes(out)
		if err != nil {
			t.Fatalf("re-parse: %v", err)
		}
		if again.PointCount() != got.PointCount() {
			t.Fatalf("point count changed: %d -> %d", got.PointCount(), again.PointCount())
		}
	})
}
