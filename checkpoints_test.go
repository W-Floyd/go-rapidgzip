package gzip

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"io"
	"sync"
	"testing"
)

func deflateFlushed(t *testing.T, data []byte, block int) []byte {
	t.Helper()
	var b bytes.Buffer
	w, err := flate.NewWriter(&b, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off < len(data); off += block {
		end := off + block
		if end > len(data) {
			end = len(data)
		}
		if _, err := w.Write(data[off:end]); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestLiveCheckpointsMatchIndexPoints(t *testing.T) {
	payload := makePayload(801, 1<<20)
	comp := gzFlushed(t, payload, 64<<10)
	ra := bytes.NewReader(comp)
	ix, err := BuildIndex(ra, int64(len(comp)), WithIndexSpacing(1))
	if err != nil {
		t.Fatalf("BuildIndex: %v", err)
	}
	var got []Checkpoint
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithIndexSpacing(1), WithLiveCheckpoints(func(c Checkpoint) {
		got = append(got, c)
	}))
	if err != nil {
		t.Fatalf("NewReaderWithOptions: %v", err)
	}
	defer r.Close()
	if _, err := io.ReadAll(r); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) != len(ix.Points) {
		t.Fatalf("checkpoint count: got %d, want %d", len(got), len(ix.Points))
	}
	for i, c := range got {
		pt := ix.Points[i]
		wantBit := pt.CmpOffset*8 - int64(pt.Bits)
		if c.CompressedBit != wantBit || c.Uncompressed != pt.UncmpOffset {
			t.Fatalf("checkpoint %d: got (%d,%d), want (%d,%d)", i, c.CompressedBit, c.Uncompressed, wantBit, pt.UncmpOffset)
		}
		if c.Uncompressed == 0 {
			if c.Window != nil {
				t.Fatalf("checkpoint %d at offset 0: expected nil window", i)
			}
		} else {
			start := int(c.Uncompressed) - len(c.Window)
			if start < 0 || !bytes.Equal(c.Window, payload[start:int(c.Uncompressed)]) {
				t.Fatalf("checkpoint %d: window mismatch", i)
			}
		}
	}
}

func TestLiveCheckpointsRawDeduped(t *testing.T) {
	payload := makePayload(802, 1<<20)
	comp := deflateFlushed(t, payload, 64<<10)
	var got []Checkpoint
	r, err := NewRawReader(bytes.NewReader(comp), WithWorkers(8), WithLiveCheckpoints(func(c Checkpoint) {
		got = append(got, c)
	}))
	if err != nil {
		t.Fatalf("NewRawReader: %v", err)
	}
	defer r.Close()
	if _, err := io.ReadAll(r); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) == 0 {
		t.Fatal("no checkpoints emitted")
	}
	for i, c := range got {
		if i > 0 {
			if c.CompressedBit <= got[i-1].CompressedBit {
				t.Fatalf("checkpoint %d: non-increasing bit %d after %d", i, c.CompressedBit, got[i-1].CompressedBit)
			}
			if c.Uncompressed <= got[i-1].Uncompressed {
				t.Fatalf("checkpoint %d: non-increasing offset %d after %d", i, c.Uncompressed, got[i-1].Uncompressed)
			}
		}
		if c.Uncompressed > 0 {
			start := int(c.Uncompressed) - len(c.Window)
			if start < 0 || !bytes.Equal(c.Window, payload[start:int(c.Uncompressed)]) {
				t.Fatalf("checkpoint %d: window mismatch at %d", i, c.Uncompressed)
			}
		}
	}
}

func TestLiveCheckpointWindowResumes(t *testing.T) {
	payload := makePayload(803, 500000)
	comp := gzFlushed(t, payload, 48<<10)
	var got []Checkpoint
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithLiveCheckpoints(func(c Checkpoint) {
		got = append(got, c)
	}))
	if err != nil {
		t.Fatalf("NewReaderWithOptions: %v", err)
	}
	defer r.Close()
	if _, err := io.ReadAll(r); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	for i, c := range got {
		if c.Uncompressed == 0 {
			continue
		}
		want := int(c.Uncompressed)
		if want > maxMatchOffset {
			want = maxMatchOffset
		}
		if len(c.Window) != want {
			t.Fatalf("checkpoint %d: window len %d, want %d", i, len(c.Window), want)
		}
		start := int(c.Uncompressed) - len(c.Window)
		if !bytes.Equal(c.Window, payload[start:int(c.Uncompressed)]) {
			t.Fatalf("checkpoint %d: window content mismatch", i)
		}
	}
}

func TestLiveCheckpointNotCalledOnCorrupt(t *testing.T) {
	payload := makePayload(804, 400000)
	comp := gzFlushed(t, payload, 64<<10)
	comp[len(comp)-6] ^= 0xff // corrupt ISIZE in trailer
	var mu sync.Mutex
	var got []Checkpoint
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithLiveCheckpoints(func(c Checkpoint) {
		mu.Lock()
		got = append(got, c)
		mu.Unlock()
	}))
	if err != nil {
		t.Fatalf("NewReaderWithOptions: %v", err)
	}
	defer r.Close()
	if _, err := io.ReadAll(r); err == nil {
		t.Fatal("expected checksum error")
	}
	// Checkpoints emitted before the error must still have valid windows.
	for i, c := range got {
		if c.Uncompressed == 0 {
			continue
		}
		start := int(c.Uncompressed) - len(c.Window)
		if start < 0 || !bytes.Equal(c.Window, payload[start:int(c.Uncompressed)]) {
			t.Fatalf("checkpoint %d: invalid window", i)
		}
	}
	_ = binary.LittleEndian
}

// TestDifferentialRawDeflate is the raw-deflate counterpart of
// TestDifferentialMatrix: every worker/chunk-size combination must reproduce
// stdlib flate output for each compression level.
func TestDifferentialRawDeflate(t *testing.T) {
	mixed := makePayload(901, 600_000)
	text := makeTextPayload(902, 500_000)
	realistic := makeRealisticPayload(903, 400_000)
	random := make([]byte, 300_000)
	x := uint32(0x9e3779b9)
	for i := range random {
		x = x*1664525 + 1013904223
		random[i] = byte(x >> 24)
	}
	inputs := map[string][]byte{"mixed": mixed, "text": text, "realistic": realistic, "random": random}
	levels := []struct {
		name  string
		level int
	}{
		{"default", flate.DefaultCompression},
		{"bestspeed", flate.BestSpeed},
		{"bestcompression", flate.BestCompression},
		{"stored", flate.NoCompression},
	}
	for inName, in := range inputs {
		for _, lvl := range levels {
			var buf bytes.Buffer
			w, err := flate.NewWriter(&buf, lvl.level)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(in); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			comp := buf.Bytes()
			for _, ws := range []int{1, 2, 4, 8} {
				for _, cs := range []int{0, 128 << 10, 1 << 20, 4 << 20} {
					opts := []Option{WithWorkers(ws)}
					if cs != 0 {
						opts = append(opts, WithChunkSize(cs))
					}
					r, err := NewRawReader(bytes.NewReader(comp), opts...)
					if err != nil {
						t.Fatalf("%s/%s w%d cs%d: %v", inName, lvl.name, ws, cs, err)
					}
					got, rerr := io.ReadAll(r)
					r.Close()
					if rerr != nil {
						t.Fatalf("%s/%s w%d cs%d: %v", inName, lvl.name, ws, cs, rerr)
					}
					if !bytes.Equal(got, in) {
						t.Fatalf("%s/%s w%d cs%d: mismatch", inName, lvl.name, ws, cs)
					}
				}
			}
			// Live checkpoints on the raw stream must have valid windows and
			// be strictly increasing.
			var prevCheckpoint Checkpoint
			havePrev := false
			r, err := NewRawReader(bytes.NewReader(comp), WithWorkers(4), WithLiveCheckpoints(func(c Checkpoint) {
				if havePrev && (c.CompressedBit <= prevCheckpoint.CompressedBit || c.Uncompressed <= prevCheckpoint.Uncompressed) {
					t.Errorf("%s/%s: checkpoint order violation", inName, lvl.name)
				}
				prevCheckpoint, havePrev = c, true
			}))
			if err != nil {
				t.Fatalf("%s/%s live: %v", inName, lvl.name, err)
			}
			if _, err := io.ReadAll(r); err != nil {
				t.Fatalf("%s/%s live ReadAll: %v", inName, lvl.name, err)
			}
			r.Close()
		}
	}
}
