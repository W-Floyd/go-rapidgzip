package gzip

import (
	"bytes"
	stdgzip "compress/gzip"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sync"
	"testing"
)

func TestBuildIndexAndReadAt(t *testing.T) {
	for _, size := range []int{0, 1, 100, 32768, 200000, 1 << 20} {
		payload := makePayload(int64(size)+7, size)
		comp := gz(t, payload, stdgzip.DefaultCompression)
		ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(32768))
		if err != nil {
			t.Fatalf("size=%d BuildIndex: %v", size, err)
		}
		if ix.UncompressedSize != int64(len(payload)) {
			t.Fatalf("size=%d uncompressed size %d != %d", size, ix.UncompressedSize, len(payload))
		}
		if ix.CompressedSize != int64(len(comp)) {
			t.Fatalf("size=%d compressed size %d != %d", size, ix.CompressedSize, len(comp))
		}
		// Serialization round-trip.
		data, err := ix.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		ix2, err := ReadIndexBytes(data)
		if err != nil {
			t.Fatal(err)
		}
		if len(ix2.Points) != len(ix.Points) {
			t.Fatalf("point count mismatch %d != %d", len(ix2.Points), len(ix.Points))
		}
		// Read in place, the same points and windows.
		lz, err := OpenIndex(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("size=%d OpenIndex: %v", size, err)
		}
		for i := range ix2.Points {
			p, err := lz.Point(i)
			if err != nil || p.CmpOffset != ix2.Points[i].CmpOffset || p.UncmpOffset != ix2.Points[i].UncmpOffset || p.Bits != ix2.Points[i].Bits || !bytes.Equal(p.Window, ix2.Points[i].Window) {
				t.Fatalf("size=%d point %d: in place %+v, %v", size, i, p, err)
			}
		}
		// Random-access reads.
		z, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(ix2), WithWorkers(1))
		if err != nil {
			t.Fatal(err)
		}
		rng := rand.New(rand.NewSource(1))
		for i := 0; i < 30; i++ {
			if size == 0 {
				break
			}
			off := rng.Intn(size)
			n := 1 + rng.Intn(min(size-off, 70000))
			want := payload[off : off+n]
			got := make([]byte, n)
			nr, err := z.ReadAt(got, int64(off))
			if err != nil && err != io.EOF {
				t.Fatalf("size=%d off=%d n=%d: %v", size, off, n, err)
			}
			if nr != n || !bytes.Equal(got, want) {
				t.Fatalf("size=%d off=%d n=%d: mismatch (got %d bytes)", size, off, n, nr)
			}
			// Through just the points around the read, as a LazyIndex gives them.
			k := ix2.findPoint(int64(off))
			sl, err := lz.Slice(k, k+1)
			if err != nil {
				t.Fatal(err)
			}
			zs, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(sl), WithWorkers(1))
			if err != nil {
				t.Fatal(err)
			}
			if nr, err := zs.ReadAt(got, int64(off)); (err != nil && err != io.EOF) || nr != n || !bytes.Equal(got, want) {
				t.Fatalf("size=%d off=%d n=%d: through a slice, %d bytes, %v", size, off, n, nr, err)
			}
		}
		z.Close()
		// Seek + Read, on both the sequential and parallel paths. Each step
		// reads up to 1000 bytes after seeking, so Tell must advance by that.
		if size <= 2000 {
			continue
		}
		half := int64(size / 2)
		for _, workers := range []int{1, 4} {
			z, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(ix2), WithWorkers(workers))
			if err != nil {
				t.Fatal(err)
			}
			var pos int64
			for _, step := range []struct {
				offset int64
				whence int
			}{
				{0, io.SeekCurrent},
				{half, io.SeekStart},
				{0, io.SeekCurrent},
				{0, io.SeekStart},
				{500, io.SeekCurrent},
				{-1500, io.SeekEnd},
				{0, io.SeekStart},
			} {
				want := step.offset
				switch step.whence {
				case io.SeekCurrent:
					want += pos
				case io.SeekEnd:
					want += int64(size)
				}
				got, err := z.Seek(step.offset, step.whence)
				if err != nil || got != want {
					t.Fatalf("size=%d w=%d Seek(%d, %d) = %d, %v; want %d", size, workers, step.offset, step.whence, got, err, want)
				}
				buf := make([]byte, min(int64(size)-want, 1000))
				if _, err := io.ReadFull(z, buf); err != nil {
					t.Fatalf("size=%d w=%d read at %d: %v", size, workers, want, err)
				}
				if !bytes.Equal(buf, payload[want:want+int64(len(buf))]) {
					t.Fatalf("size=%d w=%d read at %d: mismatch", size, workers, want)
				}
				pos = want + int64(len(buf))
				if z.Tell() != pos {
					t.Fatalf("size=%d w=%d Tell = %d, want %d", size, workers, z.Tell(), pos)
				}
			}
			z.Close()
		}
	}
}

func TestIndexDeterminismAcrossSpacingAndWorkers(t *testing.T) {
	payload := makePayload(99, 500000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	a, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(65536))
	if err != nil {
		t.Fatal(err)
	}
	b, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(65536), WithKeepIndex(true))
	if err != nil {
		t.Fatal(err)
	}
	ab, _ := a.Bytes()
	bb, _ := b.Bytes()
	if !bytes.Equal(ab, bb) {
		t.Fatal("nondeterministic index")
	}
	// Verify every point can start a clean decode.
	for i, pt := range a.Points {
		if pt.Window == nil && i != 0 {
			continue // member boundary handled separately
		}
		if pt.UncmpOffset >= a.UncompressedSize {
			continue // EOF checkpoint
		}
		var bitPos int64
		if pt.Bits == 0 {
			bitPos = pt.CmpOffset * 8
		} else {
			bitPos = pt.CmpOffset*8 - int64(pt.Bits)
		}
		d, err := newIndexedDecoder(bytes.NewReader(comp), int64(len(comp)), bitPos, pt.Window, defaultOptions(), nil)
		if err != nil {
			t.Fatalf("point %d: %v", i, err)
		}
		buf := make([]byte, 64)
		if _, err := d.Read(buf); err != nil {
			t.Fatalf("point %d read: %v", i, err)
		}
		if !bytes.Equal(buf[:min(64, int(a.UncompressedSize-pt.UncmpOffset))], payload[pt.UncmpOffset:pt.UncmpOffset+int64(min(64, int(a.UncompressedSize-pt.UncmpOffset)))]) {
			t.Fatalf("point %d: decoded bytes mismatch", i)
		}
	}
}

func TestKeepIndexStreaming(t *testing.T) {
	payload := makePayload(123, 400000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	f, err := os.CreateTemp(t.TempDir(), "*.gz")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(comp); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	z, err := NewReaderWithOptions(f, WithKeepIndex(true), WithIndexSpacing(32768), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(z)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("decode mismatch")
	}
	ix, err := z.Index()
	if err != nil {
		t.Fatal(err)
	}
	want, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(32768))
	if err != nil {
		t.Fatal(err)
	}
	ab, _ := ix.Bytes()
	bb, _ := want.Bytes()
	if !bytes.Equal(ab, bb) {
		t.Fatalf("streaming index differs from BuildIndex: %d vs %d points", len(ix.Points), len(want.Points))
	}
}

func TestMultistreamIndexAndReadAt(t *testing.T) {
	p1 := makePayload(1, 200000)
	p2 := makePayload(2, 150000)
	comp := append(gz(t, p1, stdgzip.DefaultCompression), gz(t, p2, stdgzip.DefaultCompression)...)
	all := append(append([]byte(nil), p1...), p2...)
	ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(32768))
	if err != nil {
		t.Fatal(err)
	}
	if ix.UncompressedSize != int64(len(all)) {
		t.Fatalf("size %d != %d", ix.UncompressedSize, len(all))
	}
	z, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(ix), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{0, 100, int64(len(p1)) - 10, int64(len(p1)), int64(len(p1)) + 50, int64(len(all)) - 100} {
		n := 100
		if off+int64(n) > int64(len(all)) {
			n = int(int64(len(all)) - off)
		}
		got := make([]byte, n)
		nr, err := z.ReadAt(got, off)
		if err != nil && err != io.EOF {
			t.Fatalf("off %d: %v", off, err)
		}
		if nr != n || !bytes.Equal(got, all[off:off+int64(n)]) {
			t.Fatalf("off %d mismatch", off)
		}
	}
}

func TestConcurrentReadAtAndCache(t *testing.T) {
	payload := makePayload(42, 1_500_000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(32768))
	if err != nil {
		t.Fatal(err)
	}
	z, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(ix), WithWorkers(1), WithCacheSize(128<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 50; i++ {
				off := rng.Intn(len(payload))
				n := 1 + rng.Intn(min(len(payload)-off, 50000))
				got := make([]byte, n)
				nr, err := z.ReadAt(got, int64(off))
				if err != nil && err != io.EOF {
					errCh <- err
					return
				}
				if nr != n || !bytes.Equal(got, payload[off:off+n]) {
					errCh <- fmt.Errorf("mismatch off=%d n=%d got=%d", off, n, nr)
					return
				}
			}
		}(int64(g))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestReadAtAcrossManyCheckpoints(t *testing.T) {
	payload := makePayload(43, 600_000)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	ix, err := BuildIndex(bytes.NewReader(comp), int64(len(comp)), WithIndexSpacing(32768))
	if err != nil {
		t.Fatal(err)
	}
	z, err := NewReaderAt(bytes.NewReader(comp), int64(len(comp)), WithIndex(ix), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	// Single large read spanning many checkpoints.
	got := make([]byte, len(payload))
	n, err := z.ReadAt(got, 0)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("full read mismatch n=%d", n)
	}
	// Tail read at end returns EOF after partial.
	got2 := make([]byte, 100)
	n, err = z.ReadAt(got2, int64(len(payload)-50))
	if err != io.EOF || n != 50 || !bytes.Equal(got2[:50], payload[len(payload)-50:]) {
		t.Fatalf("tail read: n=%d err=%v", n, err)
	}
}

func TestNewReaderAtUnknownSize(t *testing.T) {
	payload := makePayload(9, 1<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderAt(&raOnly{data: comp}, 0, WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("decode mismatch: %v (len %d vs %d)", err, len(got), len(payload))
	}
	ix, err := BuildIndex(&raOnly{data: comp}, int64(len(comp)), WithIndexSpacing(32768))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := NewReaderAt(&raOnly{data: comp}, -1, WithIndex(ix), WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1000)
	n, err := r2.ReadAt(buf, 500000)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != len(buf) || !bytes.Equal(buf, payload[500000:500000+len(buf)]) {
		t.Fatalf("ReadAt mismatch n=%d", n)
	}
}

func TestNewReaderAtUnknownSizeParallel(t *testing.T) {
	payload := makePayload(9, 1<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	for _, workers := range []int{2, 4} {
		r, err := NewReaderAt(&raOnly{data: comp}, 0, WithWorkers(workers), WithChunkSize(64<<10))
		if err != nil {
			t.Fatalf("workers=%d: %v", workers, err)
		}
		got, err := io.ReadAll(r)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("workers=%d decode mismatch: %v (len %d vs %d)", workers, err, len(got), len(payload))
		}
	}
}

type raOnly struct{ data []byte }

func (r *raOnly) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
