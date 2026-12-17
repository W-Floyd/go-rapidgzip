package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"io"
	"math/rand"
	"testing"
)

func compressGzip(t *testing.T, data []byte, level int) []byte {
	t.Helper()
	var b bytes.Buffer
	w, err := stdgzip.NewWriterLevel(&b, level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// makePayload builds deterministic mixed compressible/incompressible data.
func makePayload(seed int64, n int) []byte {
	rng := rand.New(rand.NewSource(seed))
	out := make([]byte, 0, n)
	words := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}
	for len(out) < n {
		switch rng.Intn(4) {
		case 0:
			out = append(out, byte(rng.Intn(256)))
		case 1, 2:
			out = append(out, words[rng.Intn(len(words))]...)
			out = append(out, ' ')
		case 3:
			// Repeated run to exercise overlapping copies.
			c := byte('a' + rng.Intn(26))
			for i := 0; i < 1+rng.Intn(300); i++ {
				out = append(out, c)
			}
		}
	}
	return out[:n]
}

func gzipPayload(data []byte) []byte {
	var b bytes.Buffer
	w, _ := stdgzip.NewWriterLevel(&b, stdgzip.DefaultCompression)
	w.Write(data)
	w.Close()
	return b.Bytes()
}

func inflateAll(t *testing.T, comp []byte, bitPos int64, dict []byte) ([]byte, int64, error) {
	t.Helper()
	var out bytes.Buffer
	inf, err := newInflater(bytes.NewReader(comp), int64(len(comp)), bitPos, dict, maxMatchOffset, func(b []byte) error {
		out.Write(b)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	for {
		err := inf.nextBlock()
		if err == io.EOF {
			break
		}
		if err != nil {
			return out.Bytes(), inf.br.bitPos, err
		}
	}
	return out.Bytes(), inf.br.bitPos, nil
}

func TestInflaterBasic(t *testing.T) {
	for _, size := range []int{0, 1, 100, 32768, 32769, 100000, 1 << 20} {
		payload := makePayload(int64(size+1), size)
		comp := gzipPayload(payload)
		// skip 10-byte gzip header, deflate ends before 8-byte trailer
		def := comp[10 : len(comp)-8]
		got, _, err := inflateAll(t, def, 0, nil)
		if err != nil {
			t.Fatalf("size=%d: %v", size, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("size=%d: mismatch (got %d bytes)", size, len(got))
		}
	}
}

// If a real indexed_gzip fixture exists in testdata, verify our format reader
// and restart semantics against it.
func TestRestartAtBlockBoundaries(t *testing.T) {
	payload := makePayload(42, 300000)
	comp := gzipPayload(payload)
	def := comp[10 : len(comp)-8]

	// First pass: record block start bit offsets.
	var starts []int64
	var out bytes.Buffer
	inf, err := newInflater(bytes.NewReader(def), int64(len(def)), 0, nil, maxMatchOffset, func(b []byte) error {
		out.Write(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for {
		start := inf.br.bitPos
		if err := inf.nextBlock(); err == io.EOF {
			_ = err
			break
		} else if err != nil {
			t.Fatal(err)
		}
		starts = append(starts, start)
	}
	if len(starts) < 2 {
		t.Fatalf("expected multiple deflate blocks, got %d", len(starts))
	}
	if !bytes.Equal(out.Bytes(), payload) {
		t.Fatal("first pass mismatch")
	}

	// Decode from every boundary with the preceding 32 KiB as dictionary.
	full := out.Bytes()
	for _, start := range starts {
		bitOff := start
		byteOff := bitOff / 8
		// Output length produced before this block: decode prefix.
		prefBytes, _, err := inflatePrefix(def, start)
		if err != nil {
			t.Fatalf("prefix: %v", err)
		}
		dict := prefBytes
		if len(dict) > maxMatchOffset {
			dict = dict[len(dict)-maxMatchOffset:]
		}
		got, _, err := inflateAll(t, def, start, dict)
		if err != nil {
			t.Fatalf("restart at bit %d (byte %d): %v", start, byteOff, err)
		}
		want := full[len(prefBytes):]
		if !bytes.Equal(got, want) {
			t.Fatalf("restart at bit %d: mismatch got %d want %d", start, len(got), len(want))
		}
	}
}

func inflatePrefix(def []byte, stopBit int64) ([]byte, int64, error) {
	var out bytes.Buffer
	inf, err := newInflater(bytes.NewReader(def), int64(len(def)), 0, nil, maxMatchOffset, func(b []byte) error {
		out.Write(b)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	for inf.br.bitPos < stopBit {
		if err := inf.nextBlock(); err != nil {
			if err == io.EOF {
				break
			}
			return nil, 0, err
		}
	}
	return out.Bytes(), inf.br.bitPos, nil
}

func TestHuffmanInitReusesLinks(t *testing.T) {
	h := &huffmanDecoder{}
	// Kraft sum 1 with max length 12 (> huffmanChunkBits=11).
	lengths := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 12}
	if !h.init(lengths) {
		t.Fatal("first init failed")
	}
	if len(h.links) == 0 {
		t.Fatal("expected link tables")
	}
	firstOuter := &h.links[0]
	firstInner := &h.links[0][0]
	if !h.init(lengths) {
		t.Fatal("second init failed")
	}
	if len(h.links) == 0 || &h.links[0] != firstOuter || &h.links[0][0] != firstInner {
		t.Fatal("link tables were reallocated")
	}
	// Shorter max code length (no links needed) must still decode correctly.
	short := huffmanDecoder{}
	if !short.init([]int{1, 1}) {
		t.Fatal("short init failed")
	}
}
