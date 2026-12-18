package gzip

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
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

// readCheckingCheckpoints drains r with small Reads and fails if a live
// checkpoint (appended to *got by the callback) is ahead of the plain text
// returned so far.
func readCheckingCheckpoints(t *testing.T, name string, r *Reader, got *[]Checkpoint) {
	t.Helper()
	buf := make([]byte, 4<<10)
	var read int64
	for {
		n, err := r.Read(buf)
		read += int64(n)
		if k := len(*got); k > 0 && (*got)[k-1].Uncompressed > read {
			t.Fatalf("%s: checkpoint at %d ahead of %d bytes read", name, (*got)[k-1].Uncompressed, read)
		}
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// TestLiveCheckpointsMatchIndexPoints checks that live checkpoints and a kept
// index match BuildIndex on every decode path, including stream-only sources
// with one worker, and that no checkpoint runs ahead of Read.
func TestLiveCheckpointsMatchIndexPoints(t *testing.T) {
	payload := makePayload(801, 1<<20)
	half := len(payload) / 2
	// Text lines end in '\n', whose high bits are zero, so a stored-block
	// header looks valid up to seven bits before each real one.
	var text bytes.Buffer
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 20000 {
		fmt.Fprintf(&text, "line %d of some plain text, repeated with a counter %x\n", i, r.Uint64()>>r.IntN(64))
	}
	inputs := map[string]struct {
		comp, plain []byte
	}{
		"single":  {gzFlushed(t, payload, 64<<10), payload},
		"members": {append(gzFlushed(t, payload[:half], 64<<10), gzFlushed(t, payload[half:], 64<<10)...), payload},
		"stored":  {gz(t, text.Bytes(), NoCompression), text.Bytes()},
	}
	type variant struct {
		src        string
		workers    int
		chunk, rep int
	}
	var variants []variant
	for _, src := range []string{"at", "stream"} {
		variants = append(variants, variant{src, 1, 0, 0})
		for _, workers := range []int{2, 4, 8, 16} {
			for _, chunk := range []int{0, 32 << 10, 64 << 10, 100 << 10, 256 << 10} {
				for rep := range 3 {
					variants = append(variants, variant{src, workers, chunk, rep})
				}
			}
		}
	}
	ref := map[string][]Checkpoint{}
	for inName, in := range inputs {
		comp, payload := in.comp, in.plain
		ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(1))
		if err != nil {
			t.Fatalf("%s: BuildIndex: %v", inName, err)
		}
		for _, v := range variants {
			src, workers := v.src, v.workers
			{
				name := fmt.Sprintf("%s %s w%d cs%d #%d", inName, src, workers, v.chunk, v.rep)
				var in io.Reader = bytes.NewReader(comp)
				if src == "stream" {
					in = readerOnly{bytes.NewReader(comp)}
				}
				var got []Checkpoint
				r, err := NewReaderWithOptions(in, WithWorkers(workers), WithChunkSize(v.chunk), WithIndexSpacing(1), WithKeepIndex(true), WithLiveCheckpoints(func(c Checkpoint) {
					got = append(got, c)
				}))
				if err != nil {
					t.Fatalf("%s: NewReaderWithOptions: %v", name, err)
				}
				readCheckingCheckpoints(t, name, r, &got)
				kept, err := r.Index()
				r.Close()
				if err != nil {
					t.Fatalf("%s: Index: %v", name, err)
				}
				if len(kept.Points) != len(ix.Points) || kept.UncompressedSize != ix.UncompressedSize {
					t.Fatalf("%s: kept index: %d points, size %d; want %d, %d", name, len(kept.Points), kept.UncompressedSize, len(ix.Points), ix.UncompressedSize)
				}
				for i, pt := range kept.Points {
					want := ix.Points[i]
					if pt.CmpOffset != want.CmpOffset || pt.Bits != want.Bits || pt.UncmpOffset != want.UncmpOffset {
						t.Fatalf("%s: kept point %d: got (%d,%d,%d), want (%d,%d,%d)", name, i, pt.CmpOffset, pt.Bits, pt.UncmpOffset, want.CmpOffset, want.Bits, want.UncmpOffset)
					}
				}
				// Every path reports the same checkpoints. For one member they
				// are the index points; at a member boundary the index keeps
				// the end of the previous member instead of the next start.
				if len(got) == 0 {
					t.Fatalf("%s: no live checkpoints", name)
				}
				want := ref[inName]
				if want == nil && inName != "members" {
					for _, pt := range ix.Points {
						want = append(want, Checkpoint{CompressedBit: pt.CmpOffset*8 - int64(pt.Bits), Uncompressed: pt.UncmpOffset})
					}
				}
				if want == nil {
					ref[inName] = got
					want = got
				}
				if len(got) != len(want) {
					t.Fatalf("%s: %d checkpoints, want %d", name, len(got), len(want))
				}
				for i, c := range got {
					if c.CompressedBit != want[i].CompressedBit || c.Uncompressed != want[i].Uncompressed {
						t.Fatalf("%s: checkpoint %d: got (%d,%d), want (%d,%d)", name, i, c.CompressedBit, c.Uncompressed, want[i].CompressedBit, want[i].Uncompressed)
					}
					if c.Uncompressed == 0 {
						if c.Window != nil {
							t.Fatalf("%s: checkpoint %d at offset 0: expected nil window", name, i)
						}
					} else {
						start := int(c.Uncompressed) - len(c.Window)
						if start < 0 || !bytes.Equal(c.Window, payload[start:int(c.Uncompressed)]) {
							t.Fatalf("%s: checkpoint %d: window mismatch", name, i)
						}
					}
				}
			}
		}
	}
}

// TestLiveCheckpointsRaw checks raw-stream live checkpoints on every decode
// path, with and without windows: strictly increasing, not ahead of the data
// ReadBuffer or Read has returned, and decoding resumes correctly at each.
func TestLiveCheckpointsRaw(t *testing.T) {
	payload := makePayload(802, 1<<20)
	comp := deflateFlushed(t, payload, 64<<10)
	for _, src := range []string{"at", "stream"} {
		for _, small := range []bool{false, true} {
			for _, workers := range []int{1, 8} {
				for _, windows := range []bool{true, false} {
					name := fmt.Sprintf("%s small=%v w%d windows=%v", src, small, workers, windows)
					var got []Checkpoint
					var delivered int64
					var pendingCheck []int // checkpoints fired during the current ReadBuffer
					opts := []Option{WithWorkers(workers), WithLiveCheckpointWindows(windows), WithLiveCheckpoints(func(c Checkpoint) {
						pendingCheck = append(pendingCheck, len(got))
						got = append(got, c)
					})}
					var r *Reader
					var err error
					if src == "stream" {
						r, err = NewRawReader(readerOnly{bytes.NewReader(comp)}, opts...)
					} else {
						r, err = NewRawReaderAt(bytes.NewReader(comp), int64(len(comp)), opts...)
					}
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					for !small {
						b, err := r.ReadBuffer()
						delivered += int64(len(b))
						for _, i := range pendingCheck {
							if got[i].Uncompressed > delivered {
								t.Fatalf("%s: checkpoint %d at %d ahead of %d bytes read", name, i, got[i].Uncompressed, delivered)
							}
						}
						pendingCheck = pendingCheck[:0]
						if err == io.EOF {
							break
						}
						if err != nil {
							t.Fatalf("%s: %v", name, err)
						}
					}
					if small {
						readCheckingCheckpoints(t, name, r, &got)
					}
					r.Close()
					if len(got) < 8 {
						t.Fatalf("%s: only %d checkpoints", name, len(got))
					}
					for i, c := range got {
						if i > 0 && (c.CompressedBit <= got[i-1].CompressedBit || c.Uncompressed <= got[i-1].Uncompressed) {
							t.Fatalf("%s: checkpoint %d: (%d,%d) not after (%d,%d)", name, i, c.CompressedBit, c.Uncompressed, got[i-1].CompressedBit, got[i-1].Uncompressed)
						}
						want := payload[max(0, int(c.Uncompressed)-maxMatchOffset):c.Uncompressed]
						switch {
						case !windows && c.Window != nil:
							t.Fatalf("%s: checkpoint %d has a window", name, i)
						case windows && c.Uncompressed > 0 && !bytes.Equal(c.Window, want):
							t.Fatalf("%s: checkpoint %d: window mismatch at %d", name, i, c.Uncompressed)
						}
						if i%5 != 0 {
							continue
						}
						// Resume from the caller's own copy of the plain text.
						var dict []byte
						if c.Uncompressed > 0 {
							dict = want
						}
						d, err := newIndexedDecoder(bytes.NewReader(comp), int64(len(comp)), c.CompressedBit, dict, rawOptionsForTest(), nil)
						if err != nil {
							t.Fatalf("%s: resume at checkpoint %d: %v", name, i, err)
						}
						buf := make([]byte, min(64<<10, len(payload)-int(c.Uncompressed)))
						if _, err := io.ReadFull(d, buf); err != nil || !bytes.Equal(buf, payload[c.Uncompressed:int(c.Uncompressed)+len(buf)]) {
							t.Fatalf("%s: resume at checkpoint %d (%d): err %v or mismatch", name, i, c.Uncompressed, err)
						}
					}
				}
			}
		}
	}
}

func rawOptionsForTest() options {
	o := defaultOptions()
	o.raw = true
	o.Multistream = false
	return o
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

// TestIndexedDecoderFinalBlock reads streams whose final block one inflater
// step decodes whole, on the one-worker indexed path (live checkpoints or
// KeepIndex over a ReaderAt): a pump that both decoded the last bytes and
// finished the stream once dropped them.
func TestIndexedDecoderFinalBlock(t *testing.T) {
	payload := makePayload(811, 200<<10)
	for _, tail := range []int{1, 100, 15046, 40 << 10} {
		// Stored blocks, then a final fixed block holding the tail, so the
		// final block carries data (compress/flate ends with an empty one).
		var bs []block
		head := payload[:len(payload)-tail]
		for len(head) > 0 {
			n := min(len(head), 60000)
			bs = append(bs, block{kind: 0, stored: head[:n]})
			head = head[n:]
		}
		var toks []tok
		for _, c := range payload[len(payload)-tail:] {
			toks = append(toks, lit(c))
		}
		bs = append(bs, block{kind: 1, toks: toks})
		rawComp, want := craft(t, bs)
		if !bytes.Equal(want, payload) {
			t.Fatal("crafted stream's plain text differs")
		}
		var gz bytes.Buffer
		gz.Write([]byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255})
		gz.Write(rawComp)
		gz.Write(binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(payload)), uint32(len(payload))))
		raw := bytes.NewBuffer(rawComp)
		for _, format := range []string{"raw", "gzip"} {
			for _, opt := range []string{"live", "keepindex"} {
				for _, readBuffer := range []bool{false, true} {
					name := fmt.Sprintf("tail=%d %s %s readBuffer=%v", tail, format, opt, readBuffer)
					opts := []Option{WithWorkers(1)}
					if opt == "live" {
						opts = append(opts, WithLiveCheckpoints(func(Checkpoint) {}))
					} else {
						opts = append(opts, WithKeepIndex(true))
					}
					var r *Reader
					var err error
					if format == "raw" {
						r, err = NewRawReaderAt(bytes.NewReader(raw.Bytes()), int64(raw.Len()), opts...)
					} else {
						r, err = NewReaderAt(bytes.NewReader(gz.Bytes()), int64(gz.Len()), opts...)
					}
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					var got []byte
					buf := make([]byte, 7000)
					for {
						var b []byte
						if readBuffer {
							b, err = r.ReadBuffer()
						} else {
							var n int
							n, err = r.Read(buf)
							b = buf[:n]
						}
						got = append(got, b...)
						if err == io.EOF {
							break
						}
						if err != nil {
							t.Fatalf("%s: %v", name, err)
						}
					}
					r.Close()
					if !bytes.Equal(got, payload) {
						t.Fatalf("%s: read %d bytes, want %d", name, len(got), len(payload))
					}
				}
			}
		}
	}
}
