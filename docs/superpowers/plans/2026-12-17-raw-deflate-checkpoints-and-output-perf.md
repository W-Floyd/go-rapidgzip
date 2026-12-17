# Raw Deflate Parallel Decode + Live Checkpoints + Output-Path Perf Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expose parallel decoding of raw DEFLATE (RFC 1951) streams with live block-boundary checkpoints, and cut the measured output-path overhead in the parallel decoder (buffer over-allocation, pool misses, per-literal bomb check, Huffman decoder churn).

**Architecture:** The speculative chunk engine in `parallel.go` already works in absolute bit positions and only wraps gzip framing in `newParDecoder`/`finishMember`. A new `raw.go` adds a raw-deflate `parDecoder` mode (no header/trailer/CRC) behind `NewRawReader` and `NewRawReaderAt`. `parDecoder` gains a `MarkMode` (`MarksNone`/`MarksIndex`/`MarksLive`) that records block marks whenever they are needed, and a `LiveCheckpoint` callback fired synchronously from `resolveChunk` as each chunk is confirmed. Output-path perf tasks change `runTask` buffer hinting, the free-list budget, `maxOutReached` polling frequency, and `huffmanDecoder.links` reuse — each gated on a measured win.

**Tech Stack:** Go stdlib only (`compress/flate` for reference tests, `hash/crc32`, `encoding/binary`, `sync/atomic`).

**Spec:** This plan covers both requests from the session on 2026-12-17: (a) "profile outs and see what could be improved" — findings summarized below; (b) "expose parallel decode of a raw deflate stream (not gzip), and needs block-boundary checkpoints as a live stream".

## Global Constraints

- No new third-party dependencies; root package stays `gzip`.
- No changes to existing public behavior/signatures. Existing tests must keep passing (`go test ./...` and `go test ./... -race`).
- Perf tasks: keep a change only if the 8-worker `BenchmarkFixtureFileDecode` on `/tmp/real1g.gz` is improved or neutral (within ±2%) AND `BENCHMARKS.md` sweep is not worse; otherwise revert the change and record why in the commit message.
- `gofmt` clean, `go vet ./...` clean after every task.
- Allocation paths in decode hot loops must stay zero-alloc; verify with existing benchmarks (`-benchmem`).

## Review Focus

1. **Raw stream with a leading or trailing garbage byte** — a raw deflate stream has no framing, so trailing bytes after the final block must be ignored (consumer sees EOF after the final block's output), and a truncated stream must return an error, not hang or silently return short output. (Task 2)
2. **Live checkpoint at chunk position 0 vs interior** — a checkpoint emitted at chunk start (`out==0`) needs the 32 KiB window before that position (from `d.hist`); an interior one needs `windowAt(out, mk.out)`. Emitting `nil` window or the wrong window silently breaks resuming from it. (Task 3)
3. **Callback re-entrancy/blocking** — the live callback runs synchronously inside `resolveChunk` on the consumer goroutine; it must not be invoked for a chunk that later fails validation, must not be invoked twice for the same boundary (dedupe across chunks), and must not deadlock if the callback calls `Reader.Close`. Document: callback must not call `Read` on the same reader. (Task 3)
4. **`live` marks on multistream gzip** — block bit positions are absolute in the file; member boundaries must reset dedupe state and emit the member's first-block checkpoint with `uncompressed` absolute offset and nil window only at member start. (Task 3)
5. **Index-mode regression** — switching `decodeSegmentScratch`'s `recordMarks bool` to `MarkMode` must keep `KeepIndex` behavior byte-identical (`TestDifferentialIndexDeterminism`, GZIDX compat fixture). (Task 3)

---

## Baseline (from profiling on 2026-12-17, 8 workers, 1 GiB fixture)

CPU (in-memory reader; file-backed harness is 90% `syscall.rawsyscalln`):
`huffSym` 21.9% flat, `memmove` 21.1% (36% of it from `copyMatch`), `byteWriter.literal` 8.2% flat, `crc32.ieeeUpdate` 6.4% flat, `pthread_cond` 6.9%, `runtime.madvise` 3.1%, `maxOutReached` 2.4% flat, `copyMatch` 10.2% cum, `findCandidateFrom` 8.7% cum, `huffmanDecoder.init` 2.0% cum.

Allocs (6 runs): `getOutBuf` 724 MB (66.9%, ~121 MB per run), `huffmanDecoder.init` 6 MB but 81.9% of objects; pool holds 25 buffers × 5,308,416 B at run end, yet every warm run misses 20× (poolLen=0) ≈ 101 MB.
`runTask` forces `hintTarget = autoChunkMax` (4 MiB) for all auto chunks → at 16 workers (target 2 MiB, avg chunk 1.98 MiB) buffers are 5.06 MiB = 2.56× slack; at 8 workers avg 3.94 MiB vs 5.06 MiB = 1.28× slack.

---

## File Structure

- Create `raw.go` — raw DEFLATE `NewRawReader` / `NewRawReaderAt` and raw-mode setup helpers.
- Modify `parallel.go` — raw mode in `newParDecoder` (`raw bool`), `runTask` buffer hint fix, `resolveChunk` live checkpoint emission, `finishMember` raw no-op.
- Modify `chunk.go` — `MarkMode` type replacing `recordMarks bool` in `decodeSegmentScratch`/`decodeSegment`.
- Modify `options.go` — `MarkMode`, `LiveCheckpoint`, `WithLiveCheckpoints`.
- Modify `markers.go` — output free-list sizing, `maxOutReached` check counter.
- Modify `inflate.go` — reuse `huffmanDecoder` link storage across blocks.
- Create `raw_test.go` — raw deflate tests (stdlib flate reference, truncation, trailing bytes, workers sweep).
- Modify `checkpoints_test.go` (create) — live checkpoint tests.
- Modify `markers_test.go` — buffer hint and maxOut poll tests.
- Modify `differential_test.go` — add raw + live checkpoint differential matrix cases.

---

### Task 1: `MarkMode` plumbing (no behavior change)

**Files:**
- Modify: `chunk.go`
- Modify: `parallel.go`
- Test: `differential_test.go` (existing tests must pass unchanged)

**Interfaces:**
- Consumes: existing `decodeSegmentScratch(ra io.ReaderAt, size, startBit, stopBit int64, targetOut, maxOut int, recordMarks bool, sc *decodeScratch) *chunk`.
- Produces: `type MarkMode uint8` with `const (MarksNone MarkMode = iota; MarksIndex; MarksLive)`; `decodeSegmentScratch(ra io.ReaderAt, size, startBit, stopBit int64, targetOut, maxOut int, marks MarkMode, sc *decodeScratch) *chunk`; `decodeSegment(..., marks MarkMode) *chunk`. `parDecoder` gains `markMode MarkMode`.

- [ ] **Step 1: Replace the bool with MarkMode in `chunk.go`**

Change `decodeSegment` and `decodeSegmentScratch` signatures to take `marks MarkMode`; inside `decodeSegmentScratch`, record marks when `marks != MarksNone`. Update all call sites in `parallel.go` (`runTask`, `acquireChunk` two calls) to pass `d.markMode`; in `newParDecoder`, set `markMode: MarksIndex` when `opts.KeepIndex && ix != nil` else `MarksNone`.

- [ ] **Step 2: Run existing suite**

Run: `go test ./... -run 'TestDifferential|TestIndexed|TestGzidx' -count=1`
Expected: PASS (identical behavior for `KeepIndex`).

- [ ] **Step 3: Commit**

```bash
git add chunk.go parallel.go
git commit -m "refactor: replace recordMarks bool with MarkMode"
```

---

### Task 2: Raw DEFLATE parallel decode (`NewRawReader`, `NewRawReaderAt`)

**Files:**
- Create: `raw.go`
- Modify: `parallel.go`
- Test: `raw_test.go`

**Interfaces:**
- Consumes: `newParallelReader(ra io.ReaderAt, base, end int64, opts Options, ix *Index) (*parallelReader, error)`, `newStreamDecoder(r io.Reader, opts Options, ix *Index) (*streamDecoder, Header, error)`, `newParDecoder(...)`.
- Produces:
  - `func NewRawReader(r io.Reader, opts ...Option) (*Reader, error)`
  - `func NewRawReaderAt(ra io.ReaderAt, size int64, opts ...Option) (*Reader, error)`
  - `parDecoder` field `raw bool`; when `raw`, `newParDecoder` sets `deflateBit = base*8`, `curBit = deflateBit`, `inMember = true`, skips `parseMemberHeader`, skips BGZF detection, forces `ms = false`, and `finishMember` marks `finished = true` on `ch.final` (no trailer read, no CRC check). `resolveChunk` skips gzip CRC accumulation when `d.raw`.

- [ ] **Step 1: Write failing tests in `raw_test.go`**

```go
func TestRawReaderMatchesStdlibFlate(t *testing.T) {
	payload := makePayload(701, 1<<20)
	var comp bytes.Buffer
	w, _ := flate.NewWriter(&comp, flate.DefaultCompression)
	w.Write(payload)
	w.Close()
	for _, ws := range []int{1, 2, 4, 8} {
		r, err := NewRawReader(bytes.NewReader(comp.Bytes()), WithWorkers(ws))
		got, err2 := io.ReadAll(r)
		// assert got == payload, err == nil, err2 == nil
	}
}

func TestRawReaderTruncatedReturnsError(t *testing.T) {
	// truncate compressed stream mid-block; io.ReadAll must return non-nil error
}

func TestRawReaderTrailingBytesIgnored(t *testing.T) {
	// append 100 random bytes after final block; io.ReadAll must equal payload and return nil error
}

func TestRawReaderAtReadAt(t *testing.T) {
	// NewRawReaderAt over the same compressed bytes, ReadAt at several offsets matches payload
}
```

- [ ] **Step 2: Run to confirm failure**

Run: `go test ./... -run TestRawReader -count=1`
Expected: FAIL `undefined: NewRawReader`.

- [ ] **Step 3: Implement `raw.go` and raw-mode branches in `parallel.go`**

`NewRawReader(r, opts...)` mirrors `NewReaderWithOptions`: for `io.ReaderAt` with known size use `newParallelReaderRaw`; for non-seekable use stream mode with `raw`; `Workers==1` uses `flate.NewReader(r)` wrapped in a `Reader` with `decompressor` (no `readHeader`). No gzip header is read; `Reader.Header` stays zero. `NewRawReaderAt` mirrors `NewReaderAt` with raw mode: sets `ra/raSize`, `resetSequential` skipped, parallel raw decoder created directly; `Seek`/`ReadAt` on a raw reader return `ErrNoIndex` unless an index is attached (Raw mode has no `parseMemberHeader`; if `WithIndex(ix)` is set and `ix.CompressedSize` matches, seek uses the existing indexed decoder with `baseBit=0`). For this task, `NewRawReaderAt` only needs sequential `Read` + parallel decoding; `Seek`/`ReadAt` return `ErrNoIndex` when no index is attached and work via `indexedDecoder` at `bitPos = point.CmpOffset*8 + point.Bits` when one is attached.

- [ ] **Step 4: Run tests**

Run: `go test ./... -run TestRawReader -count=1 && go test ./... -race -run TestRawReader -count=1`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add raw.go raw_test.go parallel.go
git commit -m "feat: raw DEFLATE parallel decode (NewRawReader, NewRawReaderAt)"
```

---

### Task 3: Live block-boundary checkpoints

**Files:**
- Modify: `options.go`, `parallel.go`, `raw.go`
- Create: `checkpoints_test.go`
- Modify: `differential_test.go`

**Interfaces:**
- Consumes: `MarkMode` (Task 1), raw mode (Task 2), `d.windowAt(out, mk.out)`, `d.hist`, `addCheckpoint`.
- Produces:
  - `type Checkpoint struct { CompressedBit int64; Uncompressed int64; Window []byte }` (Window = last ≤ 32 KiB preceding bytes; nil for the first checkpoint at offset 0; caller owns the slice).
  - `type LiveCheckpoint func(Checkpoint)`
  - `func WithLiveCheckpoints(fn LiveCheckpoint) Option` — sets `Options.LiveCheckpoints`; when non-nil, `newParDecoder` sets `markMode = MarksLive` even without `KeepIndex`.
  - `parDecoder` fields `liveCheckpoint LiveCheckpoint`, `liveLastBit int64` (dedupe: last emitted boundary bit, init `-1`).

- [ ] **Step 1: Write failing tests in `checkpoints_test.go`**

```go
func TestLiveCheckpointsMatchIndexPoints(t *testing.T) {
	// gzip flushed every 64 KiB, 1 MiB payload, 4 workers, WithLiveCheckpoints:
	// collect checkpoints; compare {CompressedBit, Uncompressed} sequence against
	// BuildIndex(f, size) points (converted CmpOffset*8 - Bits -> bitPos). Window
	// bytes at each point must equal the preceding 32 KiB of payload (zero-padded
	// at offset 0).
}

func TestLiveCheckpointsRawDeduped(t *testing.T) {
	// raw deflate flushed every 64 KiB, WithLiveCheckpoints, 8 workers:
	// checkpoints strictly increasing, no duplicates, every Uncompressed is a
	// block boundary (verify by decoding from the checkpoint with a fresh flate
	// reset via bit offset is not public; instead verify monotonic + window
	// matches payload[unc-window:unc]).
}

func TestLiveCheckpointWindowResumes(t *testing.T) {
	// for each checkpoint with Window != nil and Uncompressed > 0, the last
	// min(32768, Uncompressed) bytes of payload before it equal Window.
}

func TestLiveCheckpointNotCalledOnCorrupt(t *testing.T) {
	// corrupt checksum on last member; no checkpoints after the corruption point?
	// assert that a failing Read returns non-nil error and checkpoints emitted
	// all lie at Uncompressed <= error position and windows are valid.
}
```

- [ ] **Step 2: Run to confirm failure**

Run: `go test ./... -run TestLiveCheckpoint -count=1`
Expected: FAIL `undefined: WithLiveCheckpoints`.

- [ ] **Step 3: Implement in `options.go` and `parallel.go`**

In `options.go`: add `LiveCheckpoints LiveCheckpoint` field + `WithLiveCheckpoints`. In `newParDecoder`: `if opts.LiveCheckpoints != nil { markMode = MarksLive; liveCheckpoint = opts.LiveCheckpoints; liveLastBit = -1 }` (keep `KeepIndex` orthogonal: if both, both run; if only KeepIndex, `MarksIndex`). In `resolveChunk`, before updating `d.curUnc`, iterate `ch.marks`; for each mark with `mk.bitPos > d.liveLastBit` (and skip `mk.out == 0 && absUnc == d.memberStart && !d.needFirstLive`? no — always emit first block of a member), compute `win := d.windowAt(out, mk.out)` (unless `mk.out == 0 && len(d.hist) == 0`, pass nil), emit `Checkpoint{CompressedBit: mk.bitPos, Uncompressed: absUnc, Window: append([]byte(nil), win...)}`, set `d.liveLastBit = mk.bitPos`. Clear/init `liveLastBit = -1` in `finishMember` on new member and `reset` paths. Do not emit for skipped/cancelled chunks (only `resolveChunk` runs on confirmed chunks).

- [ ] **Step 4: Run tests**

Run: `go test ./... -run TestLiveCheckpoint -count=1 && go test ./... -race -run TestLiveCheckpoint -count=1`
Expected: PASS.

- [ ] **Step 5: Add differential matrix cases and commit**

Add to `differential_test.go` `TestDifferentialMatrix`: raw-deflate cases for each level (`gz` payload stripped of gzip header/trailer via `flate.NewWriter` directly) and a live-checkpoint case comparing collected checkpoints to `BuildIndex` points.

```bash
git add options.go parallel.go raw.go checkpoints_test.go differential_test.go
git commit -m "feat: live block-boundary checkpoints (WithLiveCheckpoints)"
```

---

### Task 4: Fix output-buffer hint for auto chunks

**Files:**
- Modify: `parallel.go`
- Test: `markers_test.go`

**Interfaces:**
- Consumes: `runTask` `hintTarget := t.hintTarget; if hintTarget <= 0 { hintTarget = d.opts.ChunkSize }`.
- Produces: no signature change; behavior change: remove the `if d.autoChunk && hintTarget < autoChunkMax { hintTarget = autoChunkMax }` override; `t.hintTarget` is set from `d.opts.ChunkSize` at schedule time and for replaced tasks in `next()` (`nt.hintTarget = d.opts.ChunkSize`).

- [ ] **Step 1: Write failing test in `markers_test.go`**

```go
func TestAutoChunkHintDoesNotForceMax(t *testing.T) {
	// construct parDecoder-like values: autoChunk=true, opts.ChunkSize=2<<20,
	// hintTarget=0 -> expected sc.outHint sizing uses 2<<20 not 4<<20.
	// Simplest: extract helper `outHintFor(hintTarget int, auto bool, chunkSize int) int`
	// and test: outHintFor(0, true, 2<<20) == (2<<20)+(2<<20)/4+64<<10.
}
```

- [ ] **Step 2: Run to confirm failure**

Run: `go test ./... -run TestAutoChunkHint -count=1`
Expected: FAIL `undefined: outHintFor`.

- [ ] **Step 3: Implement `outHintFor`**

```go
func outHintFor(hintTarget int, auto bool, chunkSize int) int {
	if hintTarget <= 0 { hintTarget = chunkSize }
	h := hintTarget + hintTarget/4 + 64<<10
	return h
}
```
Use it in `runTask` (remove the autoChunkMax override) and in the `next()` replacement task creation set `nt.hintTarget = d.opts.ChunkSize`.

- [ ] **Step 4: Run tests + measure**

Run: `go test ./... -run 'TestOutBuf|TestAutoChunk' -count=1`
Then `go test -run '^$' -bench 'BenchmarkFixtureFileDecode/workers=8' -benchmem -benchtime=3x` with `BENCH_FIXTURE_IN=/tmp/real1g.gz`; compare B/op and MB/s against pre-change baseline (expect B/op down, MB/s within noise or better).

- [ ] **Step 5: Commit**

```bash
git add parallel.go markers_test.go
git commit -m "perf: size auto output hint from resolved chunk size, not autoChunkMax"
```

---

### Task 5: Eliminate steady-state output pool misses

**Files:**
- Modify: `markers.go`
- Test: `markers_test.go`

**Interfaces:**
- Consumes: `maxOutFreeEntries`, `maxOutFreeBytes`, `outFree`.
- Produces: `maxOutFreeBytes` raised (or scaled) so a full worker pipeline can retain its working set; no signature change.

- [ ] **Step 1: Measure the required working set**

From the earlier profile: 20 misses/run at 8 workers, pool holds 25 buffers of ~5 MiB = ~133 MiB, bytes limit 192 MiB. With Task 4 buffers shrink to ~1.25×target. Set `maxOutFreeEntries = 128` and `maxOutFreeBytes = 512 << 20` (or compute `(workers + 2*readAhead + 4) * outHint` once the decoder starts — if computed, store in `parDecoder` and call `setOutPoolLimit(maxEntries, maxBytes)`; document that the pool is process-global and the largest live decoder wins). Prefer the simple constants change. Write a test:

```go
func TestOutBufPoolRetainsPipelineWorkingSet(t *testing.T) {
	// put 50 buffers of 4 MiB (= 200 MiB > current 192 MiB budget); assert every
	// one is retained (len(outFree.list) == 50 after puts, then drain with
	// getOutBuf(4<<20) and assert each returns cap >= 4<<20 without allocating
	// a fresh backing array — check by pointer identity of the first element).
}
```

- [ ] **Step 2: Run to confirm failure**

Run: `go test ./... -run TestOutBufPoolRetains -count=1`
Expected: FAIL (currently only ~48 of 50 buffers fit within 192 MiB).

- [ ] **Step 3: Raise limits**

Change constants in `markers.go`; note in a comment these are sized for ~16 workers × 4 MiB × lookahead.

- [ ] **Step 4: Run tests + measure RSS**

Run: `go test ./... -run TestOutBufPool -count=1`
Then `BENCH_FIXTURE_IN=/tmp/real1g.gz go test -run '^$' -bench 'BenchmarkFixtureFileDecode/workers=8' -benchmem -benchtime=3x`; check `-memprofile` that `getOutBuf` allocations per run drop toward 0. Watch peak RSS (should rise by ≤ ~300 MiB).

- [ ] **Step 5: Commit**

```bash
git add markers.go markers_test.go
git commit -m "perf: raise output buffer pool budget to hold pipeline working set"
```

---

### Task 6: Reduce `maxOutReached` polling frequency

**Files:**
- Modify: `markers.go`, `inflate.go`
- Test: `markers_test.go`

**Interfaces:**
- Consumes: `byteWriter.maxOutReached()` called at `inflate.go:612` (per literal), `:694` (per match), `:752` (per stored block).
- Produces: `byteWriter.maxCheck int` (next output length at which to check) and `byteWriter.shouldCheckMax() bool` returning `b.maxOut > 0 && len(b.out) >= b.maxCheck`; `b.maxCheck` initialized to `b.maxOut - maxChunkOvershoot`? No — the guard must trip when output exceeds `maxOut`. Keep exact semantics: check only when `len(b.out) > b.maxOut - max(64<<10, something)`. Simplest exact-semantics form: `shouldCheckMax` checks `len(b.out) > b.maxOut` only when called every 256 literals: maintain `litCount uint16` in `byteWriter`, increment in `literal`, and in huffmanBlock check `if f.bw.litCounter&255 == 0 && f.bw.maxOutReached()`. A single literal adds 1 byte, so checking every 256 literals can overshoot `maxOut` by at most 255 bytes; tests must pin the guard still returns `ErrTooLarge` for an expanding stream.

- [ ] **Step 1: Write failing test in `markers_test.go`**

```go
func TestMaxOutGuardOvershootBounded(t *testing.T) {
	// Decode a highly-compressible gzip (repeated text, 2 MiB, flate.DefaultCompression)
	// through the parallel decoder with ChunkSize 256 KiB and MaxChunkRatio 1 so each
	// chunk's maxOut is 64 MiB floor? Too big — instead call decodeSegmentScratch directly
	// with maxOut = 1<<20 and assert errors.Is(ch.err, ErrTooLarge) AND len(ch.out) <= 1<<20 + 4096.
	// The 4096 bound is impossible today: the guard trips at the first literal past maxOut
	// only because it is checked every literal — the test still fails once we remove the
	// per-literal check unless a boundary check backs it up, so also decode a block ending
	// just past maxOut (incompressible-stored block of maxOut+100 bytes) and assert ErrTooLarge.
}
```

- [ ] **Step 2: Run to confirm failure**

Run: `go test ./... -run TestMaxOutGuardOvershootBounded -count=1`
Expected: the stored-block case fails (a stored block currently checks once at the end, so the 4096 bound may pass; if both pass, add a 300 KiB stored-block case with maxOut 1<<20 and bound maxOut+256 to force the check granularity).

- [ ] **Step 3: Implement counter-based check in `inflate.go:612`**

Add `litCount uint32` to `byteWriter`; in `literal`, `b.litCount++`; in `huffmanBlock` literal branch:
```go
f.bw.literal(byte(v))
if f.bw.litCount&255 == 0 && f.bw.maxOutReached() {
	return ErrTooLarge
}
```
Leave the match (`:694`) and stored-block (`:752`) checks unchanged (they are per-match/per-block, not per-byte). After the literal loop in `huffmanBlock`, when the block ends on symbol 256, the per-match check at `:694` and the stored-block check at `:752` still bound overshoot; to keep the cap exact at chunk end, in `decodeSegmentScratch` after the loop add `if maxOut > 0 && len(bw.out) > maxOut { ch.err = ErrTooLarge; return ch }`.

- [ ] **Step 4: Run tests + benchmark**

Run: `go test ./... -run 'TestMaxOut|TestDifferential' -count=1`
Then `BENCH_FIXTURE_IN=/tmp/real1g.gz go test -run '^$' -bench 'BenchmarkFixtureFileDecode/workers=8' -benchmem -benchtime=5x`; expect `literal`/`maxOutReached` CPU down a few %; keep only if neutral/better.

- [ ] **Step 5: Commit**

```bash
git add markers.go inflate.go markers_test.go
git commit -m "perf: poll maxOut guard every 256 literals"
```

---

### Task 7: Reuse `huffmanDecoder.links` storage across blocks

**Files:**
- Modify: `inflate.go`
- Test: `inflate_test.go` (existing behavior tests) + allocation assertion

**Interfaces:**
- Consumes: `huffmanDecoder.init(lengths []int) bool`, `inflater.h1`, `inflater.h2`.
- Produces: no signature change; `huffmanDecoder.init` reuses existing `links` backing arrays when size matches instead of `make` per init (`h.links = make([][]uint32, n)` and `h.links[off] = make([]uint32, numLinks)` at `inflate.go:74,80`). Pool the inner `[]uint32` slices in a small `sync.Pool` or store a per-inflater free list `u32Free [][]uint32`; zero them before reuse (`clear`), since stale entries could otherwise decode valid-looking garbage if any slot not overwritten — `init` overwrites every slot? It writes `linktab[off]` for `off := reverse; off < len(linktab); off += 1 << (n-11)`; with multiple symbols filling all slots by Kraft equality, every slot is written; but on invalid/incomplete code return false mid-way—zero before use to be safe.

- [ ] **Step 1: Write failing allocation test**

```go
func TestHuffmanInitReusesLinks(t *testing.T) {
	h := &huffmanDecoder{}
	// Kraft-sum 1 with max length 12 (> huffmanChunkBits=11):
	lengths := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 12}
	if !h.init(lengths) {
		t.Fatal("first init failed")
	}
	if len(h.links) == 0 {
		t.Fatal("expected link tables")
	}
	first := &h.links[0][0]
	if !h.init(lengths) {
		t.Fatal("second init failed")
	}
	if len(h.links) == 0 || &h.links[0][0] != first {
		t.Fatal("link tables were reallocated")
	}
}
```

- [ ] **Step 2: Run to confirm failure**

Run: `go test ./... -run TestHuffmanInitReuses -count=1`
Expected: FAIL (new backing arrays allocated).

- [ ] **Step 3: Implement reuse**

In `huffmanDecoder`, keep `links [][]uint32`; in `init`, do not `*h = huffmanDecoder{}` on reset — instead clear `h.min = 0`, `h.linkMask = 0`, and keep `links` only if `cap(h.links) >= needed` and each reused inner slice has `len >= numLinks` and `cap` sufficient for current `numLinks`; if `numLinks` differs, reallocate as needed and clear (`clear(tab)`). Keep fixed `h.chunks` reset (`clear(h.chunks[:])` — currently `*h = huffmanDecoder{}` zeroes chunks). Also reuse across blocks in `inflater`: `init` takes a `*huffmanDecoder` and it is called on the same `f.h1`/`f.h2` each block, so no extra plumbing is needed.

- [ ] **Step 4: Run full tests + measure**

Run: `go test ./... -count=1 && go test ./... -race -run 'TestInflate|TestDifferential' -count=1`
Then `BENCH_FIXTURE_IN=/tmp/real1g.gz go test -run '^$' -bench 'BenchmarkFixtureFileDecode/workers=8' -benchmem -benchtime=5x`; expect allocation objects/op drop dramatically (was 81.9% of objects) and MB/s neutral/better.

- [ ] **Step 5: Commit**

```bash
git add inflate.go inflate_test.go
git commit -m "perf: reuse huffmanDecoder link tables across blocks"
```

---

### Task 8: Final gate + docs

**Files:**
- Modify: `README.md` (document `NewRawReader`/`NewRawReaderAt` and `WithLiveCheckpoints` in the Options/API sections)
- Modify: `BENCHMARKS.md` (regenerate via `scripts/bench-chunksize.sh` and `scripts/bench-klauspost.sh` if perf tasks land)

- [ ] **Step 1: Full gate**

Run: `go test ./... -count=1 && go test ./... -race -count=1 && go vet ./... && gofmt -l .`
Expected: all pass; `gofmt -l .` prints nothing.

- [ ] **Step 2: Regenerate benchmarks** (if Tasks 4–7 changed numbers)

Run: `BENCH_FIXTURE_IN=/tmp/real1g.gz ./scripts/bench-chunksize.sh` and `BENCH_SIZE_MB=1024 BENCH_BLOCK_KIB=64 BENCH_CORPUS=realistic BENCHTIME=1s ./scripts/bench-klauspost.sh`.
Commit updated `BENCHMARKS.md`.

- [ ] **Step 3: Update README and commit**

Document raw deflate constructors and live checkpoints with a short example.

```bash
git add README.md BENCHMARKS.md
git commit -m "docs: raw deflate readers and live checkpoints; refresh benchmarks"
```
