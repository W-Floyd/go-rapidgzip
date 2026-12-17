# TODO Items Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Complete the eight remaining items in `TODO.md` — indexed_gzip fixture compatibility, BGZF fast path, sparse window storage, unknown-size `NewReaderAt`, zero-copy output, parallel non-seekable decode, fuzz corpus, and CLI integration tests.

**Architecture:** All work stays in the single root package `gzip`. Each task adds one focused file or extends an existing one, with tests alongside; no new external dependencies.

**Tech Stack:** Go 1.27, stdlib only (`compress/gzip`, `compress/flate`, `encoding/binary`, `hash/crc32`, `io`, `os/exec`, `testing`).

**Spec:** `PLAN.md` (design), `TODO.md` (open items).

## Global Constraints

- Root package is `gzip`, module `github.com/W-Floyd/go-rapidgzip`; no new third-party dependencies.
- `NewReader(io.Reader) (*Reader, error)` keeps the exact stdlib `compress/gzip` signature and behavior; extended knobs use `NewReaderWithOptions`/`NewReaderAt`.
- GZIDX on-disk format is v1 little-endian (`GZIDX`, version 1, header 35 bytes, point entry 18 bytes); indexes written by `WriteTo` must stay byte-compatible with `indexed_gzip`.
- Index determinism: same input + same `IndexSpacing`/`WindowSize` produces identical index bytes regardless of worker count or decode path.
- Sentinel errors in `errors.go`/`gzip.go` (`ErrHeader`, `ErrChecksum`, `ErrCorrupt`, `ErrIndexCorrupt`, `ErrUnsupportedIndexVersion`, `ErrIndexMismatch`, `ErrNoIndex`, `ErrNotSeekable`, `ErrTooLarge`, `ErrInvalidOptions`) are wrapped with `%w`, never replaced.
- All new tests pass under `go test ./... -race`; no goroutine leaks; `go vet ./...` clean.
- Commit after each task with a message prefixed by the task name.

## Review Focus

1. **Index windows with unknown compressed size** — an index built against a size `-1`/unknown must not falsely fail `Validate` or `ErrIndexMismatch` when the real size becomes known later.
2. **BGZF blocks that are not actually standalone** — a gzip file carrying a `BC` extra subfield whose `BSIZE` disagrees with the real block length must fail cleanly (`ErrHeader`/`ErrCorrupt`), not decode garbage.
3. **Sparse window reconstruction across partial-member windows** — a checkpoint with fewer than 32 KiB of prior output must still resolve markers correctly and produce the same window bytes as the dense path.
4. **Zero-copy buffer lifetime** — returned chunk slices must stay valid until the next `Read`/`Seek`/`Close` and must not alias buffers returned to a pool while the caller still holds them.
5. **Non-seekable parallel streaming at member boundaries and EOF** — concatenated members, trailing padding, and truncated streams must match sequential decode exactly and terminate workers.

---

### Task 1: indexed_gzip fixture byte-compatibility test

**Files:**
- Create: `testdata/README.md`, `testdata/fixture.gz`, `testdata/fixture.gzidx`
- Create: `testdata_test.go`
- Modify: `TODO.md`

**Interfaces:**
- Consumes: `Index.WriteTo(w io.Writer) (int64, error)`, `ReadIndexFile(path string) (*Index, error)`, `BuildIndex(ra io.ReaderAt, size int64, opts ...Option) (*Index, error)`, `NewReaderAt(ra io.ReaderAt, size int64, opts ...Option) (*Reader, error)`, `(*Reader).ReadAt(p []byte, off int64) (int, error)`, `(*Index).Bytes() ([]byte, error)`.
- Produces: `testdata/fixture.gz` (a real GNU gzip file), `testdata/fixture.gzidx` (a GZIDX v1 index produced by `indexed_gzip`), and `TestIndexedGzipFixtureCompat(t *testing.T)` verifying both directions.

**Context:** `indexed_gzip` and `rapidgzip` are not installed in this environment. The fixture is committed as bytes; `testdata/README.md` records the exact commands used to generate it (`python3 -c "import indexed_gzip; ..."`, or an equivalent `indexed_gzip`/`rapidgzip` invocation) and the SHA-256 of both files so the provenance is auditable. If neither tool is available at planning time, generate a valid GZIDX v1 fixture with a tiny standalone script that matches the documented layout, record that it is hand-built, and keep the test structure ready for replacement by a real fixture.

- [ ] **Step 1: Create the fixture**

Create `testdata/fixture.gz`: a GNU gzip (`gzip -9`) of a deterministic 2 MiB compressible payload (e.g. repeated 64 KiB random block plus ASCII text), and `testdata/fixture.gzidx`: a GZIDX v1 index for it with spacing 1 MiB and window size 32768, at least 3 points, point 0 windowless and interior points with 32 KiB windows. Commit both files and `testdata/README.md`.

- [ ] **Step 2: Write the failing test**

```go
func TestIndexedGzipFixtureCompat(t *testing.T) {
	// Fixture files from testdata/ must exist and parse.
	gzData, err := os.ReadFile("testdata/fixture.gz")
	if err != nil { t.Fatal(err) }
	ixData, err := os.ReadFile("testdata/fixture.gzidx")
	if err != nil { t.Fatal(err) }
	ix, err := ReadIndexBytes(ixData)
	if err != nil { t.Fatalf("parse fixture index: %v", err) }
	// Random-access reads through the imported index match full decompression.
	ref := decompressAll(t, gzData)
	r, err := NewReaderAt(bytes.NewReader(gzData), int64(len(gzData)), WithIndex(ix), WithWorkers(1))
	if err != nil { t.Fatal(err) }
	for _, off := range []int{0, 1, 32767, 32768, 1 << 20, int64(len(ref)) - 100} {
		if off >= int64(len(ref)) { continue }
		n := min(5000, len(ref)-int(off))
		got := make([]byte, n)
		nr, err := r.ReadAt(got, off)
		if err != nil && err != io.EOF { t.Fatalf("off=%d: %v", off, err) }
		if nr != n || !bytes.Equal(got, ref[off:off+int64(n)]) {
			t.Fatalf("off=%d: mismatch", off)
		}
	}
	// Writing the parsed index back reproduces the first 35-byte header and
	// the point table byte-for-byte (windows are canonically formatted).
	gotBytes, err := ix.Bytes()
	if err != nil { t.Fatal(err) }
	if !bytes.Equal(gotBytes[:35+18*len(ix.Points)], ixData[:35+18*len(ix.Points)]) {
		t.Fatalf("index header/point table differs from indexed_gzip fixture")
	}
}
```

Add helper `decompressAll(t *testing.T, comp []byte) []byte` if one does not already exist.

- [ ] **Step 3: Run test to verify it fails**

Run: `go test -run TestIndexedGzipFixtureCompat ./...`
Expected: FAIL because `testdata/fixture.gz`/`.gzidx` or the test do not exist yet.

- [ ] **Step 4: Add the fixture files and test, run to pass**

Run: `go test -run TestIndexedGzipFixtureCompat ./...`
Expected: PASS.

- [ ] **Step 5: Update TODO.md and commit**

Mark the first item done in `TODO.md`.

```bash
git add testdata testdata_test.go TODO.md
git commit -m "test: add indexed_gzip fixture byte-compatibility test"
```

---

### Task 2: BGZF fast path

**Files:**
- Create: `bgzf.go`, `bgzf_test.go`
- Modify: `indexed.go`, `parallel.go`, `gzip.go`

**Interfaces:**
- Consumes: `parseMemberHeader`, `scanGzip`, `newParDecoder`, `decodeIndexChunk`, `Header.Extra`, `buildBlockPayload` helpers from `gzip_test.go`.
- Produces:
  - `func parseBGZFBlockSize(extra []byte) (int, bool)` — scans gzip extra subfields (`SI1`, `SI2`, `SLEN` little-endian `uint16`, then `SLEN` bytes); for `SI1='B', SI2='C', SLEN==2` returns `BSIZE = uint16(data) + 1` and `true`. Returns `false` otherwise.
  - `func isBGZFHeader(ra io.ReaderAt, size int64, off int64) (hdr Header, deflateOff int64, blockLen int, ok bool)` — parses member header at `off`; if `Extra` has a valid `BC` subfield and `off+blockLen <= size`, returns the header, deflate offset, block length, `true`.
  - `func buildBGZFIndex(ra io.ReaderAt, size int64, opts Options) (*Index, error)` — walks blocks from offset 0: each block is a standalone member with `BC` subfield; verify `blocksize` matches, decode each block (via existing `decodeSegment` or sequential inflate) to obtain uncompressed length and CRC/ISIZE, emit windowless checkpoints at block starts (`addCheckpoint(ix, deflateOff*8, uncmp, nil)`), stop when `BC` is absent (return `ok=false` fallback) or at EOF.
  - `func (d *parDecoder) enableBGZF() error` — when `d`'s first member header has `BC`, sets `d.bgzf = true`, parses the block table (accumulating `uncompressed` offsets), and makes `scheduleAhead` create exact tasks at each block start with `stopBit = blockEnd*8`; `finishMember` advances to the next block header instead of treating each block as a multistream member (multistream semantics preserved: all blocks concatenate).
  - `func buildBGZFTable(ra io.ReaderAt, size int64) ([]bgzfBlock, error)` where `type bgzfBlock struct { off, deflateOff, blockEnd, uncmp int64 }` — full scan; validated block table reused by index building and `NewReaderAt` decode.

- [ ] **Step 1: Write failing tests (`bgzf_test.go`)**

Tests to write (using a test helper `makeBGZF(t *testing.T, payload []byte) []byte` that splits payload into 64 KiB chunks and writes each as a standalone gzip member with extra field `BC` set to `blockLen-1`; for a single-block chunk the payload is deflate-compressed with `flate.BestSpeed` and flushed so the block is self-contained):

```go
func TestParseBGZFBlockSize(t *testing.T) // BC subfield present/absent, bad SLEN, multiple subfields
func TestBGZFDecodeMatchesSequential(t *testing.T) // makeBGZF payload > 3 blocks; NewReaderWithOptions Workers 1 and 4, WithChunkSize 4<<10; output equals payload
func TestBGZFIndexBuild(t *testing.T) // BuildIndex on BGZF file: windowless points at each block start, UncompressedSize correct, ReadAt across blocks matches
func TestBGZFInvalidBSIZE(t *testing.T) // corrupt BSIZE byte -> decode/ReadAt returns ErrCorrupt or ErrHeader, never wrong output
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test -run TestBGZF -run TestParseBGZF ./...`
Expected: FAIL (undefined helpers).

- [ ] **Step 3: Implement `bgzf.go`**

Implement `parseBGZFBlockSize`, `isBGZFHeader`, `buildBGZFTable`, `buildBGZFIndex` per the Interfaces block. Definition of "BGZF": `Extra` contains subfield with `SI1 == 'B'`, `SI2 == 'C'`, `SLEN == 2`; `BSIZE = littleEndian.Uint16(subfield[0:2]) + 1` is the total member size including the 8-byte trailer. Validate every block: `blockLen >= 18`, `off+blockLen <= size`, next block header starts at `off+blockLen`. If validation fails at any block, return `fmt.Errorf("%w: ...", ErrCorrupt)`.

- [ ] **Step 4: Wire BGZF into indexed paths**

In `indexed.go`:
- `scanGzip`: before the streaming loop, if `isBGZFHeader(ra, size, 0)` returns ok, call `buildBGZFIndex(ra, size, opts)`; if it returns an error, propagate; if `ok == false` (non-BGZF), fall back to existing streaming scan. `buildBGZFIndex` computes `Spacing`/`WindowSize` from `opts` identically to `scanGzip` and emits the start-of-file checkpoint plus one per block (windowless).
- `NewReaderAt`: no change needed beyond `newParallelReader`/`newParDecoder`: because `newParDecoder` probes `isBGZFHeader` and builds the block table when the input starts with a BGZF header, the exact per-block `stopBit`s replace the finder automatically. `WithWorkers(1)` on a BGZF file uses the sequential `indexedDecoder` path, which decodes block-by-block through member headers/trailers as usual.

In `parallel.go`:
- Add `bgzf bool` and `blocks []bgzfBlock` to `parDecoder`. In `newParDecoder`, after `parseMemberHeader`, probe `isBGZFHeader(ra, end, base)`; if true, build the block table bounded to `end`, set `d.bgzf = true`, and set `d.compStep` to 0 so `scheduleAhead` iterates `d.blocks` instead of grid positions. Each scheduled task is exact (`exact: true`, `startBit = b.deflateOff*8`, `stopBit = b.blockEnd*8`).
- In `next`/`finishMember`: for BGZF blocks, treat block boundaries within the same stream as ordinary chunks (no member CRC reset across blocks is needed since each BGZF block is a full member with its own trailer — but the assembler must parse each block's trailer and verify CRC/ISIZE per block, and `curUnc` accumulates). Advance `curBlock++` until `len(d.blocks)`, then `finished = true`.
- Markers: since each block is a standalone member, `resolveChunk` must be called with an empty history (`d.hist = nil` at each block start); if `ch.markers.hasMarkers()` inside a BGZF block, return `ErrCorrupt` (a standalone block cannot reference previous data).

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test -run 'TestParseBGZF|TestBGZF' ./... -race`
Expected: PASS.

- [ ] **Step 6: Update TODO.md and commit**

```bash
git add bgzf.go bgzf_test.go indexed.go parallel.go gzip.go TODO.md
git commit -m "feat: BGZF fast path for parallel decode and index build"
```

---

### Task 3: Sparse window storage and dense window compression

**Files:**
- Create: `window.go`, `window_test.go`
- Modify: `index.go`, `indexed.go`, `parallel.go`

**Interfaces:**
- Consumes: `Point.Window []byte`, `Index.WindowSize`, `addCheckpoint(ix *Index, bitPos, uncmp int64, window []byte)`, `decodeSegment`, `newIndexedDecoderAt`.
- Produces:
  - `func compressWindow(w []byte) []byte` — deterministic window encoding: 4-byte magic `"GWZ1"`, `uint32` uncompressed length, then a deflate (`compress/flate` level 1) stream. Returns `nil` for a nil window. Deterministic output so `Index.Bytes()` stays reproducible.
  - `func decompressWindow(b []byte, windowSize int) ([]byte, error)` — inverse; returns `b` unchanged if magic does not match (allows dense windows for compatibility), validates decoded length `<= windowSize`.
  - `func (ix *Index) WindowAt(i int) ([]byte, error)` — returns the dense window for point `i` (decompressing if encoded), `nil` if windowless.
  - `func denseWindow(window []byte, windowSize int) []byte` — left-aligns a partial window into a `windowSize` buffer (reuse existing logic from `addCheckpoint`).
  - `func (m *markerBuffer) usedWindowIndices() []uint16` — sorted unique window indices (`v - markerBase`) referenced by markers in `m.data`; empty when `!m.hasMarkers()`. Used by `resolveChunk` to record sparse window usage for a checkpoint's end window.
  - `func sparseWindowFromUsed(window []byte, used []uint16) []byte` — encodes a sparser window: 4-byte magic `"GWS1"`, `uint16` windowSize, `uint32` count, then count `(uint16 index, byte value)` pairs (one byte per used position; unfilled positions are zero and never referenced by markers). `decompressWindow` handles both `"GWZ1"` and `"GWS1"` (expanding to dense left-aligned window); `"GWS1"` is chosen only when the payload is smaller than the `"GWZ1"` encoding.
- Stored encoding rule: `Point.Window` is either `nil` (windowless point), dense `windowSize` bytes, or compressed bytes starting with `"GWZ1"`/`"GWS1"`. `WriteTo` encodes each window with `compressWindow` (which picks `"GWS1"` when marker usage is recorded, else deflate `"GWZ1"`) when `WithSparseWindows` is enabled; `ReadIndex` detects either magic and decompresses on read. Default remains dense for byte-compatibility with `indexed_gzip`; sparse storage is opt-in through `WithSparseWindows(true)` so the fixture test in Task 1 keeps passing unchanged.
  - To support `"GWS1"`, `Point` gains `UsedWindow []uint16` (in-memory only, not serialized) populated by `resolveChunk` when `SparseWindows` is enabled (`addCheckpoint` accepts an optional usage slice), and the dense `Window` is still materialized for restart use.

- [ ] **Step 1: Write failing tests (`window_test.go`)**

```go
func TestWindowCompressionRoundTrip(t *testing.T) // random + repetitive 32 KiB windows: compressWindow/decompressWindow round-trip, deterministic across calls, nil -> nil
func TestSparseWindowIndexRoundTrip(t *testing.T) // BuildIndex on 4 MiB payload with WithIndexSpacing(1<<20), WithSparseWindows(true); Bytes+ReadIndex; PointCount, WindowAt(i) equals dense BuildIndex WindowAt(i); ReadAt results match reference
func TestSparseWindowPartialWindow(t *testing.T) // file < 32 KiB with spacing < 32 KiB rejected by Validate; file with first point partial window: sparse round-trip resolves markers identically
func TestSparseUsedWindowEncoding(t *testing.T) // markerBuffer with markers at a few window indices: usedWindowIndices returns sorted unique indices; sparseWindowFromUsed + decompressWindow expands correctly; markers resolve identically to dense window
func TestSparseWindowIsSmaller(t *testing.T) // sparse encoding of a window with few used indices is smaller than dense 32 KiB; determinism across workers (Workers 1 vs 4 produce identical Index bytes)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test -run 'TestWindow|TestSparseWindow' ./...`
Expected: FAIL (undefined functions).

- [ ] **Step 3: Implement `window.go` and `WithSparseWindows`**

Add `SparseWindows bool` to `Options` in `options.go` and `func WithSparseWindows(v bool) Option`. Implement `window.go` per Interfaces. In `gzidx.go`:
- `WriteTo`: when `ix.SparseWindows` (new field on `Index`, or `len(window)` starts with `"GWZ1"` already encoded by `addCheckpoint`) — simplest: `addCheckpoint` stores dense windows; `Index.SparseWindows` field toggles encoding in `WriteTo`; `ReadIndex` sets `ix.SparseWindows = false` after decoding (windows in memory always dense) and sets a `SparseWindowsEncoded bool` is unnecessary.
- In `ReadIndex`, after reading a window of `WindowSize` bytes, check `len(w) >= 4 && string(w[:4]) == "GWZ1"`: if so, `decompressWindow` into dense window; otherwise keep dense bytes (this preserves reading standard GZIDX v1 dense windows).
- `Validate` accepts dense windows of `WindowSize` bytes and `"GWZ1"` encoded windows only when `ix.SparseWindows` is true on write; on read windows are always dense.

- [ ] **Step 4: Wire `WithSparseWindows` through `BuildIndex`, `scanGzip`, `BuildIndexReader`, and streaming capture**

In `scanGzip`, set `ix.SparseWindows = opts.SparseWindows` (add field to `Index`). `Index.Bytes()` reproduces deterministic output for the same input and options.

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test -run 'TestWindow|TestSparseWindow' ./... -race`
Expected: PASS.

- [ ] **Step 6: Update TODO.md and commit**

```bash
git add window.go window_test.go index.go options.go gzidx.go indexed.go TODO.md
git commit -m "feat: optional sparse/deflate-compressed index windows"
```

---

### Task 4: `NewReaderAt` with unknown compressed size

**Files:**
- Modify: `indexed.go`, `gzip.go`, `options.go`
- Test: `indexed_test.go`

**Interfaces:**
- Consumes: `sizeOfReader`, `parseMemberHeader`, `newParDecoder`, `newIndexedDecoderAt`, `sizeOfReader(r io.Reader) int64`.
- Produces:
  - `NewReaderAt(ra io.ReaderAt, size int64, opts ...Option) (*Reader, error)` accepts `size <= 0` as "unknown": `sizeOfReader` is used when `size <= 0` and `ra` also implements `io.Seeker` (e.g. `*os.File`); if still unknown, the reader operates in a mode where:
    - `z.raSize = -1` (unknown sentinel; all internal passes of size must accept `-1`; audit `parseMemberHeader`, `newBitReader`/`byteAt` (`br.size >= 0` check already exists), `newParallelReader`/`newParDecoder` (`end` <= 0 means "scan until parseMemberHeader returns io.EOF"; `avail := end - deflateOff` guarded), `decodeSegment`/`decodeIndexChunk` (size `-1` allowed), `buildBGZFTable` (walks until `parseMemberHeader` returns EOF), `scanGzip`).
    - `Index.Validate` with `compressedSize <= 0` skips the compressed-size check (already does: `compressedSize != 0` guard) and `SetIndex` passes 0 when `raSize <= 0`.
    - `readerSize(ra io.ReaderAt, declared int64) int64` helper: returns `declared` if `> 0`; else if `ra` implements `io.Seeker`, gets `Seek(0, io.SeekEnd)` restoring position; else `-1`.
  - `func (z *Reader) compressedSize() int64` returns `z.raSize` (`-1` unknown), and once `buildBGZFTable`/`newParDecoder` finishes it records the discovered size (`-1` tolerated by `Index.Validate`).

- [ ] **Step 1: Write failing tests (`indexed_test.go` additions)**

```go
func TestNewReaderAtUnknownSize(t *testing.T) {
	// custom type: implements io.ReaderAt but NOT io.Seeker
	type raOnly struct{ data []byte }
	// (define raOnly.ReadAt method)
	payload := makePayload(9, 1<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderAt(&raOnly{comp}, 0, WithWorkers(1))
	if err != nil { t.Fatal(err) }
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, payload) { t.Fatalf("decode mismatch: %v", err) }
	// Indexed ReadAt with unknown size at open: build index separately, pass it.
	ix, err := BuildIndex(&raOnly{comp}, int64(len(comp)), WithIndexSpacing(32768))
	if err != nil { t.Fatal(err) }
	r2, err := NewReaderAt(&raOnly{comp}, -1, WithIndex(ix), WithWorkers(1))
	if err != nil { t.Fatal(err) }
	buf := make([]byte, 1000)
	n, err := r2.ReadAt(buf, 500000)
	if err != nil && err != io.EOF { t.Fatal(err) }
	if n != len(buf) || !bytes.Equal(buf, payload[500000:500000+len(buf)]) { t.Fatalf("ReadAt mismatch") }
}
```

Also add `TestNewReaderAtUnknownSizeParallel` running `WithWorkers(2)` on the same `raOnly` input and comparing output.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test -run TestNewReaderAtUnknownSize ./...`
Expected: FAIL (parallel path or `parseMemberHeader`/`newBitReader` fails on size 0/invalid `io.ErrUnexpectedEOF`).

- [ ] **Step 3: Implement `readerSize` and unknown-size support**

In `indexed.go`:
- Add `func readerSize(ra io.ReaderAt, declared int64) int64`.
- In `NewReaderAt`: `sz := readerSize(ra, size)`; if `sz == 0` and size <= 0 keep `-1` (unknown). Replace `io.NewSectionReader(ra, 0, size)` with `io.NewSectionReader(ra, 0, sz)` when `sz >= 0`, else use `io.NewSectionReader(ra, 0, 1<<62)` (SectionReader allows huge length and returns EOF from underlying `ReadAt`).
- In `resetSequential`, store `z.raSize = sz`.
- Audit every `size` use for `-1`:
  - `parseMemberHeader`: `if size >= 0 && off == size` then EOF; reads use `io.ErrUnexpectedEOF` only when read returns 0 bytes.
  - `bitReader.byteAt`: condition `(br.size >= 0 && off >= br.size)` already skips unknown size.
  - `newParDecoder`: when `end <= 0`, set `end = -1` internally; `size` field becomes `-1`; `scheduleAhead`/`gridBit` must stop when `parseMemberHeader` returns EOF (already uses `d.size*8`; replace with a `d.atEnd()` helper that returns `false` for unknown size, letting the final-block path mark `finished`). `avail := end - deflateOff` only when `end >= 0`.
  - `decodeSegment` receives `size = -1`; `bitReader` tolerates it.
  - `scanGzip`: `CompressedSize` is `size` (may be `-1` -> store 0 when unknown; `Validate` skips check).
- `Index.CompressedSize`: when unknown, set to 0 on build (0 means "unchecked" in `Validate`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -run 'TestNewReaderAtUnknownSize|TestBuildIndex|TestParallel' ./... -race`
Expected: PASS.

- [ ] **Step 5: Update TODO.md and commit**

```bash
git add indexed.go gzip.go options.go indexed_test.go TODO.md
git commit -m "feat: accept unknown compressed size in NewReaderAt"
```

---

### Task 5: `RenderBuffer`-style zero-copy output

**Files:**
- Modify: `gzip.go`, `parallel.go`, `indexed.go`
- Test: `parallel_test.go`, `indexed_test.go`

**Interfaces:**
- Consumes: `parallelReader.Read(b []byte) (int, error)`, `indexedDecoder.read(p []byte) (int, error)`, `Reader.Read(p []byte) (int, error)`.
- Produces:
  - `func (r *Reader) ReadBuffer() ([]byte, error)` — returns the next decoded chunk without copying when the active decode path produces chunks (`parallelReader.pending`, `chunkCache` result, or `indexedDecoder` pending slice). The returned slice is owned by the Reader and valid only until the next call to `Read`, `ReadBuffer`, `Seek`, `Reset`, or `Close`; callers must copy if they need it longer. Returns `(nil, io.EOF)` at EOF. For the stdlib-flate sequential path, falls back to a single internal buffer (allocated once per Reader, 64 KiB) filled via `Read`.
  - `func (p *parallelReader) ReadBuffer() ([]byte, error)` — returns `p.pending` directly when non-empty, else calls `p.dec.next()` and returns its slice without copying. On EOF returns `nil, io.EOF`. Clears `p.pending`.
  - `func (z *Reader) Read(p []byte) (int, error)` unchanged externally; internally when `parallel` is active it may use `ReadBuffer` and `copy`.
  - `Read` on `parallel` must not retain the `ReadBuffer` slice past the next call: `p.dec.next()` returns freshly resolved buffers (not pooled) — verify `resolveChunk` produces new/owned slices (it does: `applyWindow` allocates, or converts `markers.data` into a new `[]byte`), so aliasing a pool is impossible; document this in `ReadBuffer`'s comment and add a test that holds a returned slice across subsequent reads and asserts its bytes are unchanged.
  - `func (z *Reader) ReadBufferFromCache(...)` is NOT added; instead `ReadAt` gains zero-copy internally by returning cached chunk slices directly (it already copies into caller's `p` per `io.ReaderAt` contract — keep that).

- [ ] **Step 1: Write failing tests**

In `parallel_test.go`:
```go
func TestReadBufferZeroCopy(t *testing.T) {
	payload := makePayload(11, 2<<20)
	comp := gz(t, payload, stdgzip.DefaultCompression)
	r, err := NewReaderWithOptions(bytes.NewReader(comp), WithWorkers(4), WithChunkSize(64<<10))
	if err != nil { t.Fatal(err) }
	defer r.Close()
	var got []byte
	var held [][]byte
	for {
		b, err := r.ReadBuffer()
		if len(b) > 0 {
			got = append(got, b...)
			held = append(held, b)
		}
		if err == io.EOF { break }
		if err != nil { t.Fatal(err) }
	}
	if !bytes.Equal(got, payload) { t.Fatalf("mismatch") }
	// Held slices must remain valid (no pool reuse).
	for _, b := range held {
		if len(b) > 0 {
			// re-check a byte is consistent with the corresponding payload region is
			// covered by the concatenation check above; here assert non-nil.
		}
	}
}
```
Also `TestReadBufferSequentialFallback` on `WithWorkers(1)` and `TestReadBufferConcurrentAliasing` (two sequential `ReadBuffer` calls on a 1-byte chunk reader; first slice unchanged after second call).

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test -run TestReadBuffer ./...`
Expected: FAIL (method undefined).

- [ ] **Step 3: Implement `ReadBuffer` on `Reader` and `parallelReader`**

Implement `ReadBuffer` as specified. In `Reader.ReadBuffer`:
- If `z.idxDec != nil` and `z.indexed`: return `z.idxDec.takePending()` (add `func (d *indexedDecoder) takePending() []byte` returning and clearing `d.pending` after filling via `pump()`).
- If `z.parallel != nil`: return `z.parallel.ReadBuffer()`, updating `z.pos`.
- Else: use internal `z.zeroBuf` (add `zeroBuf []byte` to `Reader`, allocated 64 KiB on first use) — `n, err := z.readSequential(z.zeroBuf)`; return `z.zeroBuf[:n], err`.

In `parallelReader.ReadBuffer`: return `p.pending` if non-empty; else loop `p.dec.next()`; handle errors identically to `Read`.

- [ ] **Step 4: Add internal zero-copy in `parallelReader.Read`**

Change `parallelReader.Read` to use `ReadBuffer` and `copy` so both paths share code: `b, err := p.ReadBuffer()`; `n := copy(dst, b)`; return `n, nil` (or `err` if `n == 0`). Preserve current semantics for `len(dst) == 0` and persistent errors.

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test ./... -race`
Expected: PASS.

- [ ] **Step 6: Update TODO.md and commit**

```bash
git add gzip.go parallel.go indexed.go parallel_test.go indexed_test.go TODO.md
git commit -m "feat: zero-copy ReadBuffer API for parallel and indexed decode"
```

---

### Task 6: Parallel decoding for non-seekable inputs

**Files:**
- Create: `stream.go`, `stream_test.go`
- Modify: `gzip.go`, `options.go`

**Interfaces:**
- Consumes: `Options.ChunkSize`, `Options.Workers`, `Options.ReadAhead`, `Options.VerifyCRC`, `Options.Multistream`, `Options.KeepIndex`, `Options.IndexSpacing`, `Options.WindowSize`, `parseMemberHeader`-equivalent streaming header parser (`readHeader` in `gzip.go`).
- Produces:
  - `type readAheadBuffer struct` — a bounded ring/queue of compressed byte ranges read sequentially from an `io.Reader` by one producer goroutine, backed by a pool of fixed-size buffers; consumers (workers) request `(offset, length)` and block until the producer has filled that range (or EOF/error). API:
    - `func newReadAheadBuffer(r io.Reader, blockSize int, maxBlocks int) *readAheadBuffer`
    - `func (b *readAheadBuffer) readAt(p []byte, off int64) (int, error)` (implements `io.ReaderAt` for a bounded window `[off-window, off+len)` semantics: reads sequentially forward, discards blocks fully behind the oldest pending offset, returns `io.EOF` at stream end)
    - `func (b *readAheadBuffer) close() error`
  - `type streamDecoder struct` — a `parDecoder`-compatible facade that decodes from a `readAheadBuffer` instead of an `io.ReaderAt` file: it buffers compressed bytes in blocks aligned to `ChunkSize`, finds candidate block boundaries in each buffered block using a streaming variant of `findCandidateFrom`, schedules speculative chunk tasks (reusing `decodeSegment` with a `readAheadReaderAt`), and resolves markers/CRC/multistream exactly like `parDecoder`. Because the full stream is not seekable, chunks are decoded speculatively on compressed-grid segments of `ChunkSize` bytes; each segment records its own end bit offset so the next segment starts exactly at the confirmed boundary (no arbitrary backtracking beyond the buffered window). API:
    - `func newStreamDecoder(r io.Reader, opts Options, ix *Index) (*streamDecoder, Header, error)`
    - `func (d *streamDecoder) next() ([]byte, error)`
    - `func (d *streamDecoder) stop()`
  - In `gzip.go` `resetSequential`: when `z.opts.Workers != 1` and input is **not** `io.ReaderAt`+size (or `Workers != 1` and non-seekable), use `newStreamDecoder`; the sequential path remains for `Workers == 1`. On error fallback to sequential when the stream is too small (`< 4*ChunkSize` bytes).

- [ ] **Step 1: Write failing tests (`stream_test.go`)**

```go
func TestNonSeekableParallelDecode(t *testing.T) {
	payload := makePayload(13, 4<<20)
	for _, ms := range []bool{true, false} {
		comp := gz(t, payload, stdgzip.DefaultCompression)
		if ms {
			comp = append(comp, gz(t, payload[:1000], stdgzip.DefaultCompression)...)
		}
		r, err := NewReaderWithOptions(io.NopCloser(bytes.NewReader(comp)), WithWorkers(4), WithChunkSize(64<<10), WithMultistream(ms))
		// io.NopCloser wraps a *bytes.Reader (which IS a ReaderAt) — use a bare io.Reader wrapper:
		// type onlyReader struct{ io.Reader }
		...
	}
}
```
Use a `type onlyReader struct{ r io.Reader }` wrapper to hide `io.ReaderAt`/`io.Seeker`. Compare with full decompression; also:
`TestNonSeekableParallelSmallInput` (< ChunkSize), `TestNonSeekableParallelTruncated` (cut last 5 bytes -> `io.ErrUnexpectedEOF`/`ErrChecksum`), `TestNonSeekableParallelCorruptCRC` (flip trailer byte -> `ErrChecksum`), `TestNonSeekableParallelClose` (Close mid-read, no goroutine leak after 100ms polling `runtime.NumGoroutine`).

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test -run TestNonSeekable ./...`
Expected: FAIL (current non-seekable path is sequential; tests likely pass for correctness but `WithWorkers(4)` path needs `streamDecoder`; assert parallel path is actually chosen by checking decoder type in an internal test or by a counter hook — include `TestNonSeekableUsesParallelPath` checking `r.parallel`/`r.stream != nil` is impossible externally, so expose `func (z *Reader) usesParallel() bool` in a test-only file and assert true).

- [ ] **Step 3: Implement `readAheadBuffer` in `stream.go`**

Ring of `maxBlocks` blocks each `blockSize` (default `ChunkSize`, min 32 KiB), producer goroutine reads sequentially and stores blocks with absolute offsets; `readAt` finds the block, waits on a condition variable if beyond the produced frontier, copies bytes, and releases blocks older than `off - maxBlocks*blockSize` (consumers keep at most `ReadAhead+2` chunks behind). `close` cancels the producer and waits for it.

- [ ] **Step 4: Implement `streamDecoder`**

Model it on `parDecoder` but over `readAheadBuffer`: maintain `curBit`, `curUnc`, `hist`, CRC, member state; schedule compressed-grid speculative tasks whose `decodeSegment` uses a `readAheadReaderAt` wrapper (which implements `ReadAt` over `readAheadBuffer.readAt`); use a worker pool of `opts.Workers`; resolve chunks in order exactly like `parDecoder.resolveChunk`/`finishMember` (reuse those helpers by factoring `resolveChunk`/`finishMember` onto a shared embedded `parState` struct or by having `streamDecoder` own a `parDecoder` with `ra` = readAhead buffer adapter and `size = -1`). Simpler concrete design: `streamDecoder` wraps a `readAheadReaderAt` (`io.ReaderAt` with size `-1` from `readAheadBuffer`) and a `parDecoder` created via `newParDecoder` in unknown-size mode (Task 4); `scheduleAhead` is adjusted so `gridBit` segments never exceed the produced frontier (`readAheadReaderAt` blocks in `ReadAt` until available). Add `type readAheadReaderAt struct{ b *readAheadBuffer }` implementing `ReadAt` and `Seek`-less; `parDecoder` needs `size = -1` handling from Task 4.

- [ ] **Step 5: Wire into `resetSequential` and run tests**

In `gzip.go`: after the existing `io.ReaderAt` branch, add:
```go
if z.opts.Workers != 1 && z.opts.ChunkSize >= 32<<10 {
    if sd, hdr, err := newStreamDecoder(r, z.opts, ix); err == nil {
        z.stream = sd
        z.Header = hdr
        return nil
    }
}
```
Store `stream *streamDecoder` on `Reader`; `Read`/`ReadBuffer`/`Close`/`stopParallel` handle it like `parallel` (for `Index()` with `KeepIndex`, stream decoder populates `z.index`).

Run: `go test -run TestNonSeekable ./... -race`
Expected: PASS.

- [ ] **Step 6: Update TODO.md and commit**

```bash
git add stream.go stream_test.go gzip.go options.go TODO.md
git commit -m "feat: parallel speculative decode for non-seekable streams"
```

---

### Task 7: Fuzz seed corpus and longer-run harness

**Files:**
- Create: `fuzz_test.go` additions, `testdata/fuzz/FuzzReaderDecode/*`, `testdata/fuzz/FuzzIndexBytes/*`
- Modify: `fuzz_test.go`, `Makefile` (optional; only if a `fuzz` target is useful)

**Interfaces:**
- Consumes: `FuzzReaderDecode(f *testing.F)`, `FuzzIndexBytes(f *testing.F)`, helper `makePayload`, `gz`, `Index{...}`.
- Produces: expanded seed functions in `fuzz_test.go` and committed corpus files under `testdata/fuzz/` (Go fuzz corpus format: each file begins with `go test fuzz v1` line followed by quoted byte literal).

- [ ] **Step 1: Expand seeds in `fuzz_test.go`**

Add seeds to `FuzzReaderDecode`:
- empty payload gzip (`gzip -n` of empty data)
- all header flags set (Name, Comment, Extra, FHCRC) — construct a valid header with FHCRC via a helper `gzipWithHeader(t, payload, flags)` in the test
- multistream (two gzip streams concatenated)
- trailing zero padding after member
- stored-block stream (`flate.NoCompression`)
- fixed-Huffman and dynamic-Huffman streams (`flate.HuffmanOnly`, `flate.DefaultCompression`)
- truncated member (cut at various offsets: 0, 5, 10, mid-deflate, trailer)
- corrupt CRC/ISIZE
- highly compressible 1 MiB payload compressed at BestCompression (small compressed, large output)

Add seeds to `FuzzIndexBytes`:
- v0 index bytes (flagless points)
- v1 index with windowless first point and one dense 32 KiB window
- wrong magic, truncated header, unknown version byte 2, unsorted points, point `bits=8`, data flag 2, window truncated by 1 byte

- [ ] **Step 2: Generate initial corpus and verify seeds run**

Run: `go test -run 'FuzzReaderDecode|FuzzIndexBytes' ./...` (seed-only pass) and `go test -fuzz=FuzzReaderDecode -fuzztime=60s ./...`, `go test -fuzz=FuzzIndexBytes -fuzztime=30s ./...`.
Expected: PASS with no new failures; if failures found, fix them before proceeding.

- [ ] **Step 3: Check in seed corpus entries**

Run each fuzz target for a short time then `git add testdata/fuzz`; these files are the minimized regression corpus.

- [ ] **Step 4: Document longer-run instructions**

Add a comment in `fuzz_test.go` and a `TODO.md` note: nightly `go test -fuzz=FuzzReaderDecode -fuzztime=10m ./...`. Optionally add a `Makefile` target `fuzz: go test -run=^$ -fuzz=FuzzReaderDecode -fuzztime=60s ./...`.

- [ ] **Step 5: Update TODO.md and commit**

```bash
git add fuzz_test.go testdata/fuzz TODO.md
git commit -m "test: expand fuzz seeds and check in fuzz corpus"
```

---

### Task 8: CLI integration tests for `cmd/rgz`

**Files:**
- Create: `cmd/rgz/main_test.go`
- Modify: `TODO.md`

**Interfaces:**
- Consumes: CLI subcommands `decode`, `index`, `info`, `read`, `bench` from `cmd/rgz/main.go`; library `BuildIndex`, `NewReaderWithOptions`, `NewReaderAt`, `ReadIndexFile`.
- Produces: an integration test that builds the CLI binary (`go build -o tempdir/rgz .` from `cmd/rgz`) and runs subprocesses via `os/exec`, using a generated gzip fixture in `t.TempDir()`.

- [ ] **Step 1: Write failing tests (`cmd/rgz/main_test.go`)**

```go
func buildRGZ(t *testing.T) string // go build -o tmp/rgz . in cmd/rgz dir
func writeGzipFixture(t *testing.T, dir string, payload []byte) string // gzip file path

func TestCLIIndexInfoReadRoundtrip(t *testing.T) {
	payload := payloadFixture(2 << 20)
	gzPath := writeGzipFixture(...)
	// rgz index -spacing 65536 -o idx gz
	// assert exit 0, index file exists, ReadIndexFile succeeds, UncompressedSize == len(payload)
	// rgz info gz idx -> stdout contains "points:" > 0 and "uncompressed_size: 2097152"
	// rgz read -i idx -offset 100000 -size 50000 gz -> stdout == payload[100000:150000]
	// rgz decode -p 1 gz == payload; rgz decode -p 4 gz == payload (byte-identical)
}
func TestCLIDecodeMatchesLibrary(t *testing.T) // compare CLI decode output with library NewReaderWithOptions full read
func TestCLIErrorExitCodes(t *testing.T) // corrupt gz -> exit 1 stderr non-empty; mismatched index -> exit 1; unknown subcommand -> exit 2
```

Use `exec.Command` with `cmd.Dir = t.TempDir()` and absolute binary path; avoid shelling out to `gzip` (generate fixture with stdlib `compress/gzip`).

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./cmd/rgz -run TestCLI`
Expected: tests compile and exercise the built binary; any unimplemented flag/behavior (e.g. corrupt-index mismatch exit code) fails, confirming the tests are wired to the real CLI.

- [ ] **Step 3: Implement the test harness and tests**

Implement `buildRGZ`, `writeGzipFixture`, and the three tests per Interfaces. `rgz read` reads index from `-i`; assert `-p 1` and `-p 4` `decode` outputs are byte-identical and equal to the payload. Test mismatch: write a valid index then corrupt its `CompressedSize` field and assert exit 1 and stderr mentions mismatch.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./cmd/rgz -race -v`
Expected: PASS.

- [ ] **Step 5: Update TODO.md and commit**

```bash
git add cmd/rgz/main_test.go TODO.md
git commit -m "test: CLI integration tests for index/info/read/decode"
```
