package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"testing"
)

// differentialCorpus builds one input of each shape the decoder must handle:
// mixed/compressible/incompressible data, stored/fixed/dynamic blocks,
// concatenated members, and BGZF.
type differentialCase struct {
	name string
	comp []byte
	want []byte
}

func buildDifferentialCases(t *testing.T) []differentialCase {
	t.Helper()
	mixed := makePayload(101, 600_000)
	text := makeTextPayload(102, 500_000)
	realistic := makeRealisticPayload(103, 400_000)
	random := make([]byte, 300_000)
	x := uint32(0x9e3779b9)
	for i := range random {
		x = x*1664525 + 1013904223
		random[i] = byte(x >> 24)
	}

	var cases []differentialCase
	add := func(name string, comp, want []byte) {
		cases = append(cases, differentialCase{name: name, comp: comp, want: want})
	}

	for _, lvl := range []struct {
		name  string
		level int
	}{
		{"default", stdgzip.DefaultCompression},
		{"bestspeed", stdgzip.BestSpeed},
		{"bestcompression", stdgzip.BestCompression},
		{"stored", stdgzip.NoCompression},
	} {
		add("mixed-"+lvl.name, gz(t, mixed, lvl.level), mixed)
		add("text-"+lvl.name, gz(t, text, lvl.level), text)
		add("realistic-"+lvl.name, gz(t, realistic, lvl.level), realistic)
		add("random-"+lvl.name, gz(t, random, lvl.level), random)
	}

	// Fixed-Huffman blocks: tiny inputs select the fixed-code path.
	small := []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	add("fixed-small", gz(t, small, stdgzip.DefaultCompression), small)

	// Flushed multi-block dynamic streams (64 KiB block granularity).
	flushed := makePayload(104, 1<<20)
	add("flushed-64k", gzFlushed(t, flushed, 64<<10), flushed)

	// Concatenated members with multistream enabled.
	var concat, concatWant []byte
	for i := 0; i < 4; i++ {
		p := makePayload(int64(200+i), 250_000)
		concat = append(concat, gz(t, p, stdgzip.DefaultCompression)...)
		concatWant = append(concatWant, p...)
	}
	add("concat-members", concat, concatWant)

	// BGZF (standalone blocks inside one gzip member).
	bgzfPayload := makePayload(300, 400_000)
	add("bgzf", buildBGZF(t, bgzfPayload, 32<<10), bgzfPayload)
	return cases
}

// buildBGZF splits payload into deflate blocks with byte-aligned flushes and
// sets BSIZE so the BGZF detection path recognizes the stream.
func buildBGZF(t *testing.T, payload []byte, block int) []byte {
	t.Helper()
	var out []byte
	for off := 0; off < len(payload); off += block {
		end := off + block
		if end > len(payload) {
			end = len(payload)
		}
		chunk := payload[off:end]
		head := []byte{
			0x1f, 0x8b, 0x08, 0x04, 0, 0, 0, 0, 0, 0xff,
			0x06, 0x00, 'B', 'C', 0x02, 0x00, 0, 0,
		}
		// Compress this block with flate via gzip writer, then take the
		// deflate payload and trailer.
		gzBytes := gz(t, chunk, stdgzip.DefaultCompression)
		def := gzBytes[10 : len(gzBytes)-8]
		bsize := len(head) + len(def) + 8 - 1
		head[16] = byte(bsize)
		head[17] = byte(bsize >> 8)
		out = append(out, head...)
		out = append(out, def...)
		out = append(out, gzBytes[len(gzBytes)-8:]...)
	}
	return out
}

// TestDifferentialMatrix compares the decoder against compress/gzip over the
// full corpus × workers × chunk-size matrix, checking bytes, CRC error
// behavior, and index determinism.
func TestDifferentialMatrix(t *testing.T) {
	cases := buildDifferentialCases(t)
	workers := []int{1, 2, 4, 8}
	chunkSizes := []int{0, 128 << 10, 256 << 10, 1 << 20, 4 << 20}

	for _, tc := range cases {
		// Reference: stdlib decode.
		ref, err := func() ([]byte, error) {
			zr, err := stdgzip.NewReader(bytes.NewReader(tc.comp))
			if err != nil {
				return nil, err
			}
			defer zr.Close()
			return io.ReadAll(zr)
		}()
		if err != nil {
			t.Fatalf("%s: stdlib decode: %v", tc.name, err)
		}
		if !bytes.Equal(ref, tc.want) {
			t.Fatalf("%s: stdlib mismatch got %d want %d", tc.name, len(ref), len(tc.want))
		}

		for _, ws := range workers {
			for _, cs := range chunkSizes {
				for _, unchecked := range []bool{false, true} {
					opts := []Option{WithUnsafeDecode(unchecked)}
					if cs != 0 { // 0: auto default
						opts = append(opts, WithChunkSize(cs))
					}
					got, err := readWithWorkers(t, tc.comp, ws, opts...)
					if err != nil {
						t.Fatalf("%s w%d cs%d unchecked=%v: %v", tc.name, ws, cs, unchecked, err)
					}
					if !bytes.Equal(got, tc.want) {
						t.Fatalf("%s w%d cs%d unchecked=%v: mismatch got %d want %d", tc.name, ws, cs, unchecked, len(got), len(tc.want))
					}
				}
			}
		}
		// Tight lookahead at 8 workers.
		got, err := readWithWorkers(t, tc.comp, 8, WithReadAhead(1))
		if err != nil {
			t.Fatalf("%s w8 readahead1: %v", tc.name, err)
		}
		if !bytes.Equal(got, tc.want) {
			t.Fatalf("%s w8 readahead1: mismatch got %d want %d", tc.name, len(got), len(tc.want))
		}
	}
}

// TestDifferentialCorruptChecksum verifies that corrupted trailers fail with
// ErrChecksum consistently across worker counts and chunk sizes, matching
// compress/gzip's checksum rejection.
func TestDifferentialCorruptChecksum(t *testing.T) {
	payload := makePayload(400, 500_000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	// A BGZF trailer mid-file, after which later blocks are already decoding.
	bgzfHead := buildBGZF(t, payload[:200_000], 32<<10)
	bgzf := append(append([]byte(nil), bgzfHead...), buildBGZF(t, payload[200_000:], 32<<10)...)
	for _, mutate := range []struct {
		name string
		comp []byte
		at   int
	}{
		{"crc", comp, len(comp) - 8},
		{"isize", comp, len(comp) - 4},
		{"bgzf-crc", bgzf, len(bgzfHead) - 8},
		{"bgzf-isize", bgzf, len(bgzfHead) - 4},
	} {
		bad := append([]byte(nil), mutate.comp...)
		bad[mutate.at] ^= 0xff
		zr, err := stdgzip.NewReader(bytes.NewReader(bad))
		if err != nil {
			t.Fatalf("%s: stdlib header: %v", mutate.name, err)
		}
		_, stdErr := io.ReadAll(zr)
		zr.Close()
		if stdErr == nil {
			t.Fatalf("%s: stdlib accepted corrupt checksum", mutate.name)
		}
		for _, ws := range []int{1, 2, 4, 8} {
			for _, cs := range []int{256 << 10, 1 << 20} {
				_, err := readWithWorkers(t, bad, ws, WithChunkSize(cs))
				if !errors.Is(err, ErrChecksum) {
					t.Fatalf("%s w%d cs%d: want ErrChecksum, got %v", mutate.name, ws, cs, err)
				}
			}
		}
	}
}

// TestDifferentialMemberBoundaries checks per-member CRC/size accounting and
// the Multistream=false stop point against compress/gzip. Each BGZF block is
// a member.
func TestDifferentialMemberBoundaries(t *testing.T) {
	var concat, wantAll []byte
	var members [][]byte
	for i := 0; i < 3; i++ {
		p := makePayload(int64(500+i), 180_000+i*7_000)
		members = append(members, p)
		wantAll = append(wantAll, p...)
		concat = append(concat, gz(t, p, stdgzip.DefaultCompression)...)
	}
	const bgzfBlock = 32 << 10

	for _, tc := range []struct {
		name  string
		comp  []byte
		first []byte
	}{
		{"members", concat, members[0]},
		{"bgzf", buildBGZF(t, wantAll, bgzfBlock), wantAll[:bgzfBlock]},
	} {
		for _, stream := range []bool{false, true} {
			read := func(opts ...Option) ([]byte, error) {
				var in io.Reader = bytes.NewReader(tc.comp)
				if stream {
					in = readerOnly{in}
				}
				z, err := NewReaderWithOptions(in, opts...)
				if err != nil {
					return nil, err
				}
				defer z.Close()
				return io.ReadAll(z)
			}
			for _, ws := range []int{1, 2, 4, 8} {
				name := fmt.Sprintf("%s stream=%v w%d", tc.name, stream, ws)
				got, err := read(WithWorkers(ws), WithChunkSize(64<<10))
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if !bytes.Equal(got, wantAll) {
					t.Fatalf("%s: all members mismatch got %d want %d", name, len(got), len(wantAll))
				}
				only, err := read(WithWorkers(ws), WithMultistream(false), WithChunkSize(64<<10))
				if err != nil {
					t.Fatalf("%s ms=false: %v", name, err)
				}
				if !bytes.Equal(only, tc.first) {
					t.Fatalf("%s ms=false: first member mismatch got %d want %d", name, len(only), len(tc.first))
				}
			}
		}
	}
}

// TestDifferentialReadBufferLifetime verifies that a buffer returned by
// ReadBuffer stays valid until the next Read/ReadBuffer call and that the
// decoder later recycles it without corrupting a caller-held copy.
func TestDifferentialReadBufferLifetime(t *testing.T) {
	payload := makePayload(600, 2<<20)
	comp := gzFlushed(t, payload, 64<<10)
	for _, ws := range []int{2, 4, 8} {
		r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(ws), WithChunkSize(128<<10))
		if err != nil {
			t.Fatalf("w%d: %v", ws, err)
		}
		var got []byte
		var prev []byte
		for {
			b, err := r.ReadBuffer()
			if len(b) > 0 {
				// The previous buffer is only recycled by this call, so its
				// copy taken on the prior iteration must still be intact.
				if prev != nil && !bytes.Equal(prev, payload[len(got)-len(prev):len(got)]) {
					r.Close()
					t.Fatalf("w%d: previously returned buffer was recycled early", ws)
				}
				prev = append(prev[:0], b...)
				got = append(got, b...)
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				r.Close()
				t.Fatalf("w%d: %v", ws, err)
			}
		}
		r.Close()
		if !bytes.Equal(got, payload) {
			t.Fatalf("w%d: mismatch got %d want %d", ws, len(got), len(payload))
		}
	}
}

// TestDifferentialIndexDeterminism checks that indexes captured while reading
// at any worker count and chunk size are byte-identical to BuildIndex with the
// same options.
func TestDifferentialIndexDeterminism(t *testing.T) {
	payload := makePayload(700, 1<<20)
	comp := gzFlushed(t, payload, 64<<10)

	for _, sparse := range []bool{false, true} {
		base := []Option{WithIndexSpacing(256 << 10), WithSparseWindows(sparse)}
		ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), base...)
		if err != nil {
			t.Fatal(err)
		}
		want, err := ix.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		for _, ws := range []int{1, 2, 4, 8} {
			for _, cs := range []int{0, 256 << 10, 1 << 20, 4 << 20} {
				opts := append([]Option{WithWorkers(ws), WithKeepIndex(true), WithChunkSize(cs)}, base...)
				r, err := NewReaderWithOptions(bytes.NewReader(comp), opts...)
				if err != nil {
					t.Fatalf("sparse=%v w%d cs%d: %v", sparse, ws, cs, err)
				}
				if _, err := io.Copy(io.Discard, r); err != nil {
					t.Fatalf("sparse=%v w%d cs%d: %v", sparse, ws, cs, err)
				}
				idx, err := r.Index()
				if err != nil {
					t.Fatalf("sparse=%v w%d cs%d: index: %v", sparse, ws, cs, err)
				}
				got, err := idx.Bytes()
				if err != nil {
					t.Fatalf("sparse=%v w%d cs%d: index bytes: %v", sparse, ws, cs, err)
				}
				r.Close()
				if !bytes.Equal(got, want) {
					t.Errorf("sparse=%v w%d cs%d: index differs from BuildIndex (%d vs %d bytes)", sparse, ws, cs, len(got), len(want))
				}
			}
		}
	}
}

// TestDifferentialCRC32MatchesStdlib verifies the decoded bytes' CRC32 equals
// the gzip trailer value, exercising the span-patched CRC path.
func TestDifferentialCRC32MatchesStdlib(t *testing.T) {
	payload := makePayload(800, 900_000)
	comp := gzFlushed(t, payload, 64<<10)
	wantCRC := crc32.ChecksumIEEE(payload)
	for _, ws := range []int{1, 2, 4, 8} {
		for _, cs := range []int{64 << 10, 256 << 10, 1 << 20} {
			got, err := readWithWorkers(t, comp, ws, WithChunkSize(cs))
			if err != nil {
				t.Fatalf("w%d cs%d: %v", ws, cs, err)
			}
			if crc32.ChecksumIEEE(got) != wantCRC {
				t.Fatalf("w%d cs%d: crc32 mismatch", ws, cs)
			}
			if fmt.Sprint(len(got)) != fmt.Sprint(len(payload)) {
				t.Fatalf("w%d cs%d: length mismatch", ws, cs)
			}
		}
	}
}
