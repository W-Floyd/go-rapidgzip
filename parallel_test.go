package gzip

import (
	"bytes"
	"compress/flate"
	stdgzip "compress/gzip"
	"errors"
	"io"
	"testing"
)

type blockBoundary struct {
	bitPos int64
	unc    int64
}

// listBlockBoundaries decodes a deflate stream and returns every block start
// bit position together with its uncompressed offset.
func listBlockBoundaries(t *testing.T, def []byte) []blockBoundary {
	t.Helper()
	var out bytes.Buffer
	inf, err := newInflater(bytes.NewReader(def), int64(len(def)), 0, nil, maxMatchOffset, func(b []byte) error {
		out.Write(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var bs []blockBoundary
	unc := int64(0)
	for {
		bs = append(bs, blockBoundary{bitPos: inf.br.bitPos, unc: unc})
		if err := inf.nextBlock(); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatal(err)
		}
		unc = int64(out.Len())
		if inf.final {
			break
		}
	}
	return bs
}

func TestFinderFindsBlockHeaders(t *testing.T) {
	payload := makePayload(7, 400000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	def := comp[10 : len(comp)-8]
	bs := listBlockBoundaries(t, def)
	dyn := 0
	for _, b := range bs {
		if b.bitPos >= int64(len(def))*8 {
			continue
		}
		typ := uint32((def[b.bitPos/8]>>uint(b.bitPos%8))&7) >> 1
		if typ == 1 {
			continue
		}
		if typ == 2 {
			dyn++
		}
		if !checkDeflateHeader(def, int(b.bitPos)) {
			t.Fatalf("block at bit %d type %d not detected", b.bitPos, typ)
		}
	}
	if dyn < 2 {
		t.Fatalf("expected dynamic blocks, got %d", dyn)
	}
}

func TestFinderRejectsRandom(t *testing.T) {
	rnd := make([]byte, 1024)
	for i := range rnd {
		rnd[i] = byte(i*73 + 11)
	}
	hits := 0
	for pos := 0; pos+64 < len(rnd)*8; pos++ {
		if checkDeflateHeader(rnd, pos) {
			hits++
		}
	}
	if hits > 3 {
		t.Fatalf("too many false positives: %d", hits)
	}
}

func TestMarkerDecodeAndWindow(t *testing.T) {
	for _, level := range []int{stdgzip.DefaultCompression, stdgzip.BestSpeed, stdgzip.NoCompression} {
		payload := makePayload(11, 600000)
		comp := gz(t, payload, level)
		def := comp[10 : len(comp)-8]
		bs := listBlockBoundaries(t, def)
		for _, b := range bs[1:] {
			if b.bitPos >= int64(len(def))*8 {
				continue
			}
			// Decode a single block from this boundary in marker mode.
			ch := decodeSegment(bytes.NewReader(def), int64(len(def)), b.bitPos, b.bitPos+1, 0, marksNone)
			if ch.err != nil {
				t.Fatalf("level %d bit %d: decode: %v", level, b.bitPos, ch.err)
			}
			var win []byte
			start := int(b.unc)
			if start > maxMatchOffset {
				win = payload[start-maxMatchOffset : start]
			} else {
				win = payload[:start]
			}
			if err := ch.spans.patch(win, ch.out); err != nil {
				t.Fatalf("level %d bit %d: patch: %v", level, b.bitPos, err)
			}
			got := ch.out
			// Compare against the payload bytes from this block onward, up
			// to the amount decoded.
			endBlock := len(bs)
			for i, bb := range bs {
				if bb.bitPos == b.bitPos {
					_ = i
					endBlock = i
					break
				}
			}
			var wantEnd int
			if endBlock+1 < len(bs) {
				wantEnd = int(bs[endBlock+1].unc)
			} else {
				wantEnd = len(payload)
			}
			want := payload[start:wantEnd]
			if !bytes.Equal(got, want) {
				t.Fatalf("level %d bit %d: mismatch got %d want %d", level, b.bitPos, len(got), len(want))
			}
		}
	}
}

func readWithWorkers(t *testing.T, comp []byte, workers int, opts ...Option) ([]byte, error) {
	t.Helper()
	all := append([]Option{WithWorkers(workers)}, opts...)
	z, err := NewReaderWithOptions(bytes.NewReader(comp), all...)
	if err != nil {
		return nil, err
	}
	defer z.Close()
	return io.ReadAll(z)
}

func TestParallelEquivalence(t *testing.T) {
	payload := makePayload(3, 3_000_000)
	for _, level := range []int{stdgzip.DefaultCompression, stdgzip.BestSpeed, stdgzip.NoCompression} {
		comp := gz(t, payload, level)
		want, err := readWithWorkers(t, comp, 1)
		if err != nil {
			t.Fatalf("level %d workers 1: %v", level, err)
		}
		if !bytes.Equal(want, payload) {
			t.Fatalf("level %d sequential mismatch", level)
		}
		for _, workers := range []int{2, 3, 4, 8} {
			got, err := readWithWorkers(t, comp, workers, WithChunkSize(256<<10))
			if err != nil {
				t.Fatalf("level %d workers %d: %v", level, workers, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("level %d workers %d: mismatch got %d want %d", level, workers, len(got), len(want))
			}
		}
	}
}

func gzFlushed(t testing.TB, data []byte, block int) []byte {
	t.Helper()
	var b bytes.Buffer
	w, err := stdgzip.NewWriterLevel(&b, stdgzip.DefaultCompression)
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

// TestChunkSizingTargetsUncompressed checks that parallel chunks track the
// requested uncompressed ChunkSize rather than a compressed byte grid, and
// that every worker count still yields identical output.
func TestChunkSizingTargetsUncompressed(t *testing.T) {
	payload := makePayload(42, 6<<20)
	// Flush every 64 KiB so deflate block granularity does not obscure the
	// chunk target.
	comp := gzFlushed(t, payload, 64<<10)
	for _, cs := range []int{256 << 10, 512 << 10, 1 << 20, 2 << 20, 4 << 20} {
		for _, workers := range []int{2, 4, 8} {
			r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(workers), WithChunkSize(cs))
			if err != nil {
				t.Fatalf("cs %d w %d: %v", cs, workers, err)
			}
			var got []byte
			sizes := []int{}
			for {
				b, err := r.ReadBuffer()
				if len(b) > 0 {
					got = append(got, b...)
					sizes = append(sizes, len(b))
				}
				if err == io.EOF {
					break
				}
				if err != nil {
					r.Close()
					t.Fatalf("cs %d w %d: %v", cs, workers, err)
				}
			}
			r.Close()
			if !bytes.Equal(got, payload) {
				t.Fatalf("cs %d w %d: mismatch got %d want %d", cs, workers, len(got), len(payload))
			}
			if len(sizes) < 2 {
				t.Fatalf("cs %d w %d: expected multiple chunks, got %v", cs, workers, sizes)
			}
			// Interior chunks should track the target uncompressed size
			// within one block plus grid drift; never the ~3x oversize that
			// a compressed-byte grid produced.
			for i := 1; i < len(sizes)-1; i++ {
				if sizes[i] < cs || sizes[i] > cs+2*64<<10 {
					t.Fatalf("cs %d w %d: interior chunk %d = %d not near target (sizes %v)", cs, workers, i, sizes[i], sizes)
				}
			}
		}
	}
}

// TestParallelVariableRatio decodes a stream whose compressibility changes
// sharply partway through, so the adaptive grid must re-derive its spacing
// without corrupting output or looping.
func TestParallelVariableRatio(t *testing.T) {
	compressible := makePayload(99, 4<<20)
	incompressible := make([]byte, 4<<20)
	rng := uint32(7)
	for i := range incompressible {
		rng = rng*1664525 + 1013904223
		incompressible[i] = byte(rng >> 24)
	}
	payload := append(append(append(append([]byte{}, compressible...), incompressible...), compressible...), incompressible...)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	for _, workers := range []int{1, 2, 4, 8} {
		got, err := readWithWorkers(t, comp, workers, WithChunkSize(1<<20))
		if err != nil {
			t.Fatalf("workers %d: %v", workers, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("workers %d: mismatch got %d want %d", workers, len(got), len(payload))
		}
	}
}

// TestChunkUsableStoredCandidate verifies that a speculative chunk found a
// few bits before the confirmed stored-block boundary (same LEN/NLEN byte)
// is accepted instead of forcing a synchronous re-decode, but only when the
// block at the boundary is itself a non-final stored block.
func TestChunkUsableStoredCandidate(t *testing.T) {
	zeros := bytes.NewReader(make([]byte, 32))
	// Byte 12 holds bits 96..103; bit 100 starts the real header.
	notStored := func(b byte) io.ReaderAt {
		in := make([]byte, 32)
		in[12] = b
		return bytes.NewReader(in)
	}
	stored := &chunk{startBit: 99, endBit: 200, firstStored: true}
	for _, tc := range []struct {
		name   string
		ch     *chunk
		curBit int64
		ra     io.ReaderAt
		want   bool
	}{
		{"stored candidate in same byte", stored, 100, zeros, true},
		// ceil((99+3)/8) = 13, ceil((102+3)/8) = 14.
		{"LEN byte differs", stored, 102, zeros, false},
		{"final block at boundary", stored, 100, notStored(1 << 4), false},
		{"Huffman block at boundary", stored, 100, notStored(1 << 6), false},
		{"non-stored candidate", &chunk{startBit: 99, endBit: 200}, 100, zeros, false},
		{"errored chunk", &chunk{startBit: 99, endBit: 200, firstStored: true, err: io.ErrUnexpectedEOF}, 100, zeros, false},
		{"exact start", &chunk{startBit: 100, endBit: 200}, 100, zeros, true},
	} {
		if got := chunkUsable(tc.ch, tc.curBit, tc.ra); got != tc.want {
			t.Errorf("%s: usable = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestParallelStoredBlocks exercises stored (NoCompression) blocks, where the
// block finder can accept a bit position earlier in the same byte as the true
// boundary. Every worker count must still deliver identical output.
func TestParallelStoredBlocks(t *testing.T) {
	var payload, comp []byte
	for i := 0; i < 8; i++ {
		p := makePayload(int64(30+i), 200_000)
		payload = append(payload, p...)
		comp = append(comp, gz(t, p, stdgzip.NoCompression)...)
	}
	for _, workers := range []int{1, 2, 4, 8} {
		got, err := readWithWorkers(t, comp, workers, WithChunkSize(64<<10))
		if err != nil {
			t.Fatalf("workers %d: %v", workers, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("workers %d: mismatch got %d want %d", workers, len(got), len(payload))
		}
	}
}

func TestParallelMultistream(t *testing.T) {
	var comp []byte
	var payload []byte
	for i := 0; i < 4; i++ {
		p := makePayload(int64(20+i), 500_000)
		payload = append(payload, p...)
		comp = append(comp, gz(t, p, stdgzip.DefaultCompression)...)
	}
	got, err := readWithWorkers(t, comp, 4, WithChunkSize(256<<10))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("mismatch got %d want %d", len(got), len(payload))
	}
	// With multistream disabled, only the first member is returned.
	only, err := readWithWorkers(t, comp, 4, WithMultistream(false), WithChunkSize(256<<10))
	if err != nil {
		t.Fatalf("read ms=false: %v", err)
	}
	if !bytes.Equal(only, payload[:500_000]) {
		t.Fatalf("ms=false mismatch got %d", len(only))
	}
}

func TestParallelCorruptChecksum(t *testing.T) {
	payload := makePayload(5, 800_000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	bad := append([]byte(nil), comp...)
	bad[len(bad)-8] ^= 0xff
	_, err := readWithWorkers(t, bad, 4, WithChunkSize(256<<10))
	if !errors.Is(err, ErrChecksum) {
		t.Fatalf("want ErrChecksum, got %v", err)
	}
}

func TestParallelKeepIndexParity(t *testing.T) {
	payload := makePayload(9, 2_000_000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	// Reference index from sequential indexed decoder.
	ref, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(65536))
	if err != nil {
		t.Fatal(err)
	}
	z, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithIndexSpacing(65536), WithKeepIndex(true), WithChunkSize(256<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	if _, err := io.ReadAll(z); err != nil {
		t.Fatal(err)
	}
	got, err := z.Index()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Points) != len(ref.Points) {
		t.Fatalf("points got %d want %d", len(got.Points), len(ref.Points))
	}
	for i := range got.Points {
		a, b := got.Points[i], ref.Points[i]
		if a.CmpOffset != b.CmpOffset || a.UncmpOffset != b.UncmpOffset || a.Bits != b.Bits || !bytes.Equal(a.Window, b.Window) {
			t.Fatalf("point %d: got %+v want %+v", i, a, b)
		}
	}
}

func TestParallelEdgeSizes(t *testing.T) {
	sizes := []int{0, 1, 31, 32, 1023, 32767, 32768, 32769, 200000}
	for _, n := range sizes {
		payload := makePayload(int64(100+n), n)
		comp := gz(t, payload, stdgzip.DefaultCompression)
		for _, workers := range []int{1, 2, 4} {
			got, err := readWithWorkers(t, comp, workers)
			if err != nil {
				t.Fatalf("size %d workers %d: %v", n, workers, err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("size %d workers %d: got %d want %d", n, workers, len(got), len(payload))
			}
		}
	}
}

func TestParallelReadChunkingAndWriteTo(t *testing.T) {
	payload := makePayload(77, 1_200_000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	z, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithChunkSize(128<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	var out bytes.Buffer
	for {
		var b [17]byte
		n, err := z.Read(b[:])
		out.Write(b[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(out.Bytes(), payload) {
		t.Fatal("byte-read mismatch")
	}
	// WriteTo path
	z2, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithChunkSize(128<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer z2.Close()
	var out2 bytes.Buffer
	if _, err := z2.WriteTo(&out2); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out2.Bytes(), payload) {
		t.Fatal("WriteTo mismatch")
	}
}

func TestResetAndClose(t *testing.T) {
	p1 := makePayload(1, 400_000)
	p2 := makePayload(2, 600_000)
	c1 := gz(t, p1, stdgzip.DefaultCompression)
	c2 := gz(t, p2, stdgzip.DefaultCompression)
	for _, workers := range []int{1, 4} {
		z, err := NewReaderWithOptions(bytes.NewReader(c1), WithWorkers(workers), WithChunkSize(128<<10))
		if err != nil {
			t.Fatal(err)
		}
		if err := z.Reset(bytes.NewReader(c2)); err != nil {
			t.Fatalf("w%d: %v", workers, err)
		}
		got, err := io.ReadAll(z)
		if err != nil {
			t.Fatalf("w%d: %v", workers, err)
		}
		if !bytes.Equal(got, p2) {
			t.Fatalf("w%d: reset mismatch", workers)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadBufferZeroCopy(t *testing.T) {
	payload := makePayload(11, 2<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithChunkSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var got []byte
	chunks := 0
	for {
		b, err := r.ReadBuffer()
		if len(b) > 0 {
			got = append(got, b...)
			chunks++
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("mismatch len %d vs %d", len(got), len(payload))
	}
	if chunks < 2 {
		t.Fatalf("expected multiple chunks, got %d", chunks)
	}
}

func TestReadBufferSequentialFallback(t *testing.T) {
	payload := makePayload(12, 300*1024)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var got []byte
	for {
		b, err := r.ReadBuffer()
		if len(b) > 0 {
			got = append(got, b...)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("mismatch len %d vs %d", len(got), len(payload))
	}
}

func TestReadBufferConcurrentAliasing(t *testing.T) {
	payload := makePayload(13, 256*1024)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithChunkSize(32<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b1, err := r.ReadBuffer()
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if len(b1) == 0 {
		t.Fatal("empty first buffer")
	}
	orig := append([]byte(nil), b1...)
	got := append([]byte(nil), b1...)
	for {
		b, err := r.ReadBuffer()
		if len(b) > 0 {
			got = append(got, b...)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(b1, orig) {
		t.Fatal("first returned slice mutated by later reads")
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("total mismatch")
	}
}

func TestResolveAutoChunkPolicy(t *testing.T) {
	const MiB = 1 << 20
	tests := []struct {
		name       string
		workers    int
		estUnc     int64
		target     int
		ratio      float64
		ratioKnown bool
		want       int
	}{
		{"8w seed", 8, -1, 0, 0.3, false, 4 * MiB},
		{"16w seed", 16, -1, 0, 0.3, false, 2 * MiB},
		{"32w seed floor", 32, -1, 0, 0.3, false, 1 * MiB},
		{"64w seed clamp", 64, -1, 0, 0.3, false, 512 << 10},
		{"incompressible cap", 8, -1, 4 * MiB, 0.9, true, 1 * MiB},
		{"ratio 0.85 boundary", 8, -1, 4 * MiB, 0.85, true, 1 * MiB},
		{"ratio 0.84 no cap", 8, -1, 4 * MiB, 0.84, true, 4 * MiB},
		{"size cap random 64MiB/8w", 8, 64 << 20, 1 * MiB, 0.99, true, 1 * MiB},
		{"size cap text 256MiB/16w", 16, 256 << 20, 4 * MiB, 0.2, true, 4 * MiB},
		{"size cap 64MiB/8w compressible", 8, 64 << 20, 4 * MiB, 0.5, true, 2 * MiB},
		{"tiny stream floor", 8, 1 << 20, 4 * MiB, 0.5, true, 256 << 10},
		{"unknown ratio leaves seed", 8, -1, 4 * MiB, 0, false, 4 * MiB},
	}
	for _, tc := range tests {
		if got := resolveAutoChunk(tc.workers, tc.estUnc, tc.target, tc.ratio, tc.ratioKnown); got != tc.want {
			t.Errorf("%s: got %d want %d", tc.name, got, tc.want)
		}
	}
}

func TestAutoChunkSizeDefaultDecodes(t *testing.T) {
	payload := makePayload(9, 64<<20)
	comp := gzFlushed(t, payload, 64<<10)
	for _, workers := range []int{2, 4, 8, 16} {
		got, err := readWithWorkers(t, comp, workers)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("w %d: err=%v equal=%v", workers, err, bytes.Equal(got, payload))
		}
	}
}

func TestAutoChunkSizeExplicitWins(t *testing.T) {
	payload := makePayload(10, 8<<20)
	comp := gzFlushed(t, payload, 64<<10)
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(8), WithChunkSize(512<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := io.Copy(io.Discard, r); err != nil {
		t.Fatal(err)
	}
	if got := parallelOf(r).dec.opts.ChunkSize; got != 512<<10 {
		t.Fatalf("explicit target changed to %d", got)
	}
}

func TestAutoChunkSizeIncompressible(t *testing.T) {
	payload := fixtureChunk("random", 5, 64<<20)
	comp := gzFlushed(t, payload, 64<<10)
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(8))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := io.Copy(io.Discard, r); err != nil {
		t.Fatal(err)
	}
	got := parallelOf(r).dec.opts.ChunkSize
	if got > 1<<20 {
		t.Fatalf("incompressible target %d, want <= 1 MiB", got)
	}
	if got < autoChunkMin {
		t.Fatalf("target %d below floor", got)
	}
}

func TestStreamModeChunkSizeFixed(t *testing.T) {
	payload := makePayload(11, 4<<20)
	comp := gzFlushed(t, payload, 64<<10)
	r, err := NewReaderWithOptions(&onlyReader{r: bytes.NewReader(comp)}, WithWorkers(8))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if parallelOf(r) == nil || parallelOf(r).stream == nil {
		t.Skip("not using stream path")
	}
	if _, err := io.Copy(io.Discard, r); err != nil {
		t.Fatal(err)
	}
	if got := parallelOf(r).dec.opts.ChunkSize; got != 1<<20 {
		t.Fatalf("stream target %d, want 1 MiB", got)
	}
}

// TestSlowConsumerHoldsReadAhead checks that a consumer that falls behind
// holds about ReadAhead decoded chunks, whatever the stream size.
func TestSlowConsumerHoldsReadAhead(t *testing.T) {
	const workers, chunk = 4, 256 << 10
	var comps [][]byte
	for _, n := range []int{8 << 20, 32 << 20} {
		var buf bytes.Buffer
		w, _ := flate.NewWriter(&buf, 6)
		_, _ = w.Write(fixtureChunk("realistic", 3, n))
		_ = w.Close()
		comps = append(comps, buf.Bytes())
	}
	for _, readAhead := range []int{1, 2, 0} {
		ra := readAhead
		if ra == 0 {
			ra = 2 * workers
		}
		for _, comp := range comps {
			opts := []Option{WithWorkers(workers), WithChunkSize(chunk),
				WithLiveCheckpoints(func(Checkpoint) {}), WithLiveCheckpointWindows(false)}
			if readAhead > 0 {
				opts = append(opts, WithReadAhead(readAhead))
			}
			// Larger buffers pooled by other tests would be handed to these chunks.
			ReleaseBuffers()
			r, err := NewRawReaderAt(bytes.NewReader(comp), int64(len(comp)), opts...)
			if err != nil {
				t.Fatal(err)
			}
			d := parallelOf(r).dec
			var peak int64
			buf := make([]byte, 64<<10)
			for {
				_, err := r.Read(buf)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				// The slowest consumer: every scheduled chunk finishes first.
				for _, pt := range d.pendingTasks {
					<-pt.done
				}
				held := int64(cap(d.prevOut))
				for _, pt := range d.pendingTasks {
					if pt.ch != nil {
						held += int64(cap(pt.ch.out)) + int64(cap(pt.ch.spans.spans))*elemSize[markerSpan]()
					}
				}
				peak = max(peak, held)
			}
			_ = r.Close()
			// Per chunk: an output buffer that may have doubled past its hint
			// by a final deflate block, plus spans.
			if bound := int64(ra+1) * 2 * int64(outHintFor(chunk)); peak > bound {
				t.Errorf("readahead %d, %d bytes compressed: held %d bytes, want <= %d", ra, len(comp), peak, bound)
			}
		}
	}
}
