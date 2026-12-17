package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"io"
	"testing"
)

// FuzzReaderDecode checks that decoding arbitrary bytes never panics and that
// when decoding succeeds with the standard library it produces the same bytes.
func FuzzReaderDecode(f *testing.F) {
	payload := makePayload(5, 20000)
	var buf bytes.Buffer
	w, _ := stdgzip.NewWriterLevel(&buf, stdgzip.DefaultCompression)
	w.Write(payload)
	w.Close()
	f.Add(buf.Bytes())
	f.Add([]byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255})
	f.Add([]byte("not gzip"))

	f.Fuzz(func(t *testing.T, data []byte) {
		std, stdErr := func() ([]byte, error) {
			r, err := stdgzip.NewReader(bytes.NewReader(data))
			if err != nil {
				return nil, err
			}
			defer r.Close()
			return io.ReadAll(r)
		}()
		ours, ourErr := func() ([]byte, error) {
			r, err := NewReaderWithOptions(bytes.NewReader(data), WithWorkers(2), WithChunkSize(64<<10))
			if err != nil {
				return nil, err
			}
			defer r.Close()
			return io.ReadAll(r)
		}()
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
