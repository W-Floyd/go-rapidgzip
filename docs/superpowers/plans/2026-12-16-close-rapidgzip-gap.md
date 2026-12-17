# Closing the Gap with rapidgzip — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the 1w/8w performance gap vs rapidgzip on the 1 GiB `realistic` fixture by making parallel chunks byte-native, cutting allocations, sizing chunks by *uncompressed* target, and speeding up the shared inflater core — with no correctness or API regressions.

**Architecture:** All work stays in the single root package `gzip`. Parallel speculative chunks decode directly into pooled `[]byte` buffers plus a sparse, sorted list of `markerSpan{dst, win, length}` window references that `resolveChunk` patches from the confirmed history. The existing `markerBuffer` symbol path is deleted once every caller (parallel, BGZF verify, tests) migrates. `parDecoder` gains an adaptive compressed grid step derived from the observed compression ratio so chunks target `ChunkSize` uncompressed bytes. Inflater-core micro-optimizations are shared by sequential (`dictDecoder`) and parallel paths and are kept only with benchmark evidence.

**Tech Stack:** Go 1.27, stdlib only (`compress/flate`, `encoding/binary`, `hash/crc32`, `io`, `sync`, `math/bits`).

**Spec:** `docs/superpowers/specs/2026-12-16-close-rapidgzip-gap-design.md`.

## Global Constraints

- No new third-party dependencies; root package `gzip`, module `github.com/W-Floyd/go-rapidgzip`.
- No public API/signature changes to `NewReader*`, `Reader`, `Index`, options, or GZIDX v1 bytes.
- Sentinel errors stay wrapped with `%w`; decoded bytes, CRC/ISIZE, and index checkpoints identical across workers and chunk sizes; index bytes deterministic across worker counts.
- Bounded pools (`maxPooledOutCap`, `maxPooledSpanCap`), no goroutine leaks, `go test ./... -race` and `go vet ./...` clean.
- `Workers: 1` stays on `seqDecoder`/`dictDecoder`; BGZF never uses spans (span ⇒ `ErrCorrupt`).
- Benchmark evidence recorded in `BENCHMARKS.md` with `scripts/bench-rapidgzip.sh` / `scripts/bench-klauspost.sh`.

## Review Focus

1. **Span propagation correctness** — matches whose source overlaps an existing span (including self-overlap / doubling) must translate and merge sub-spans, not copy placeholder bytes as literals.
2. **Window coordinate semantics** — `win` uses the same left-aligned 32 KiB coordinate space as the old `markerBase + n - dist`; partial windows reject `win < 32768-len(window)`.
3. **Unresolved markers / BGZF** — any span resolved in BGZF mode or out of window range returns `ErrCorrupt` wrapped.
4. **Task stop boundary & maxOut** — stop at first block boundary where emitted ≥ target, never loop forever; bomb guard still enforced.
5. **Buffer ownership** — returned `ReadBuffer` slices never recycled while held by the caller; all pooled buffers returned on Close/error/cancel.

---

### Task 1: Span-patch focused tests + byte-native chunk primitives

**Files:** `markers.go`, `chunk.go`, `inflate.go`, `parallel.go`, `bgzf.go`, `markers_span_test.go` (new)

**Interfaces:**
- `type markerSpan struct { dst, win, length int }` (in `chunk.go`)
- `type spanList struct { spans []markerSpan }` with `add(dst, win, length int)` (append + merge adjacent/overlapping in win coordinate), `reset()`, `patch(window, out []byte) error` (validates `win >= 32768-len(window)`, `win+length <= 32768`; fills `out[dst:dst+length]` from `window[win+length-dstOffset ...]` — exact formula: byte at dst+i comes from `window[win+i - (32768-len(window))]`).
- `type byteWriter struct { out []byte; spans spanList }` implementing the inflater's parallel output: `literal(b)`, `copyMatch(dist, length)`.
  - `n = len(out)`; if `dist > n`: prefix `pre=min(dist-n,length)`, `first = 32768 + n - dist`; append `pre` placeholder zeros and `spans.add(n, first, pre)`; then continue with `dist=n` internal.
  - Internal copy `source = [n-dist, n)`: append length bytes by doubling copy from the bytes already in `out` (this correctly propagates any placeholder bytes and, since a placeholder's matching span was already recorded at its source, no new span is required at the destination **except** when the destination range extends beyond what a single span describes — see below).
  - Span translation rule: for every span `s` overlapping the source range `[n-dist, n)`, its intersection `[is, ie)` maps to destination `[n + (is - (n-dist)), ...)` with same `win` offset (`s.win + (is - s.dst)`), and must be added to spans for the destination sub-range that is actually produced within `[n, n+length)`. Implement by tracking spans in a sorted slice and, in `copyMatch`, iterating existing spans that intersect the source range and adding shifted copies; then append bytes with overlap doubling.
- `getChunk`/`putChunk` + `chunk` struct fields: `out []byte`, `spans spanList` (replacing `markers *markerBuffer`), `outCRC uint32`, `crcDone bool`. Pools: `chunkPool`, `spanPool` (cap `maxPooledSpanCap = 1<<16` spans), `outPool`.
- `decodeSegment(ra, size, startBit, stopBit, maxOut, recordMarks, scratch *decodeScratch) *chunk` where `decodeScratch` holds the 64 KiB `bitReader` buffer (and reusable `chunk.marks` slice). `decodeSegment` creates a byte-output inflater; on success finalizes CRC in worker if `len(spans)==0`.
- `bitReader` accepts a scratch buffer (`newBitReaderBuf`), `byteAt` uses it; `parDecoder` owns one `decodeScratch` per worker (passed via a worker-local pool or task field).

**Steps:**
- [ ] Write `markers_span_test.go` (failing first): chunk start inside long match (chunk begins mid-stream, tests both placeholder + initial window reference), repeated overlapping copies from a span (dist < span length, doubling), span merging/splitting when internal copy overlaps two spans, span at member end (final block boundary), unresolved marker error (`win < validStart` and out-of-range), BGZF rejects span, and a differential mini-test over a generated payload vs `compress/gzip` for 1,2,4,8 workers and several ChunkSizes.
- [ ] Implement `markerSpan`/`spanList`/`byteWriter` and switch `inflater` marker mode to the byte output (`out *byteWriter`, `maxOut` checked on `len(out.out)`).
- [ ] Migrate `decodeSegment`, `parallel.go` worker/`resolveChunk`, `bgzf.go` `verifyBGZFBlock`, `parallel_test.go` `TestMarkerDecodeAndWindow`; delete `markerBuffer`/`markerPool`/`applyWindow`/`usedWindowIndices` and adapt `window_test.go`'s `TestSparseUsedWindowEncoding` (test `spanList.usedWindowIndices()` instead).
- [ ] Run `go test ./... -race`.
- [ ] Benchmark: `BENCH_FIXTURE_OUT=/tmp/real.gz BENCH_SIZE_MB=1024 BENCH_BLOCK_KIB=64 BENCH_CORPUS=realistic go test -run TestWriteBenchFixture .` then `go test -bench BenchmarkFixtureFileDecode -benchmem`.
- [ ] Commit: `parallel: byte-native chunks with sparse window spans`.

### Task 2: Pooling and allocation reduction

**Files:** `markers.go`/`chunk.go`, `parallel.go`, `finder.go`, `inflate.go`, `stream.go`

**Interfaces:**
- `finder.go`: `findCandidate(ra, size, absBit, maxBits int64, scratch []byte)`; `parDecoder`/task scratch per worker; `checkDeflateHeaderAt` uses pooled/stack 4 KiB buffer.
- `bitReader` uses the per-worker 64 KiB scratch buffer (no alloc per task).
- `decodeScratch` also carries reusable `marks` slice capacity; `acquireChunk`/`resolveChunk` return `chunk` to pool after `prevOut` recycling in `resolveChunk` (only after previous returned slice invalidated, i.e., after `putOutBuf(d.prevOut)`).
- `windowAt` only called from checkpoint loop (unchanged); `updateHist` reuses `d.hist` capacity (verify with `-memprofile`).
- `chunkPool`/`spanPool` byte caps.

**Steps:**
- [ ] Add a benchmark/allocation test asserting steady-state allocs/op or total bytes are reduced (compare `-benchmem` before/after; add `TestParallelNoLeak`? keep existing).
- [ ] Implement scratch plumbing and chunk/span pooling; ensure `Close`/error/cancel returns pending chunks.
- [ ] `go test ./... -race`; record alloc reduction.
- [ ] Commit: `parallel: pool chunk/span buffers and reuse per-worker decode scratch`.

### Task 3: Uncompressed-target chunk sizing + adaptive grid

**Files:** `parallel.go`, `options.go` (docs only), `stream.go`, `parallel_test.go`

**Interfaces:**
- `parTask` gets `targetOut int` and `stopAtOut bool`; `inflater`/`decodeSegment` stops at the first block boundary where `emitted >= targetOut` (stored in `decodeSegment` current offset) or `maxOut`, returning `endBit` at that boundary and `final` only if final block reached.
- `parDecoder`: `compStep` starts as a compressed guess (`ChunkSize` bytes, bounded by `end`/workers and floor 16 KiB, as today); after each confirmed chunk with `len(out)>0`, update `ratio = compressedBitsConsumed / uncompressedBytes` (exponential moving average or exact cumulative from member start), set `compStep = clamp(int64(float64(ChunkSize)*ratio/8), 16KiB, 4MiB)`; grid lines computed from `deflateBit + g*compStep*8`. `size==-1` path works (seek tasks block in ReadAt; stop condition is output-based so no compressed limit needed except stream EOF handling).
- Scheduling: lookahead `workers + readAhead + 1`; after `resolveChunk` advances `curBit`, `curGrid = gridIndex(curBit)`; `scheduleAhead` continues; `acquireChunk` waits for the pending task at `curGrid`; if completed usable → use; if completed unusable → sync decode; if not scheduled → sync decode. Keep `cancelSkipped` and replacement logic; skip requeue when existing task is already `chunkUsable`.

**Steps:**
- [ ] Write failing tests: `TestChunkSizingTargetsUncompressed` (chunk `len(out)` in [ChunkSize, ChunkSize+maxBlockOut] for sparse ChunkSizes 256K..4M, and index parity across workers), `TestParallelVariableRatio` (mixed compressible/incompressible stream) and re-run `TestParallelEquivalence` across chunk sizes.
- [ ] Implement `stopAtOut` in `decodeSegment` loop and adaptive grid in `parDecoder`; adjust `stream.go` safe-discard calculation (`gridBit(curGrid)/8`) still valid.
- [ ] `go test ./... -race`.
- [ ] Sweep ChunkSize 256K/512K/1M/2M/4M × 1/2/4/8 workers on realistic fixture; record table in `BENCHMARKS.md` (append under a sweep subsection; keep existing marker-generated tables intact).
- [ ] Commit: `parallel: adaptive compressed grid targeting uncompressed ChunkSize`.

### Task 4: Inflater core speedup (shared)

**Files:** `inflate.go`, `inflate_test.go`, `bench_test.go`

**Interfaces (shapes):**
- `huffmanDecoder`: try `huffmanChunkBits=12` (array 4096) first; benchmark vs 11.
- Length/dist tables: `var lenBase [29]uint16`, `lenExtra [29]uint8`, `distBase [30]uint16`, `distExtra [30]uint8` indexed by `v-257` / `distSym`.
- `fill()`: 4-byte refill when `nb<32` already; add single u64 load path (load 8 bytes into accumulator without overflow when `nb<=56`? conservative) — measure.
- Match copy in `dictDecoder`/`byteWriter`: word-at-a-time for short non-overlap (`dist >= 8`), keep doubling for overlap.

**Steps:**
- [ ] Add `BenchmarkSequentialDecode` / `BenchmarkParallelDecode` baseline capture.
- [ ] Implement each micro-opt separately, run `go test ./... -race` and `go test -bench 'Sequential|FixtureFileDecode' -benchmem`, keep only changes with measurable gain; revert regressions (e.g. naive len/dist table previously regressed 512→484 MB/s).
- [ ] Commit per kept change or one squashed `inflate: table-driven length/dist and faster match copy (measured gains)`.

### Task 5: Verification gate + benchmarks

**Files:** `parallel_test.go`, new differential test file, `scripts/bench-rapidgzip.sh`, `BENCHMARKS.md`

**Steps:**
- [ ] Differential test across corpora (text, mixed, realistic, random, stored, fixed/dynamic, concatenated members, BGZF) × workers {1,2,4,8} × ChunkSize {256K,1M,4M} vs `compress/gzip`: bytes, CRC error behavior, member boundaries, `ReadBuffer` slice-lifetime test, index determinism workers/sparse/dense.
- [ ] `go test ./... -race`, `go vet ./...`.
- [ ] `BENCH_SIZE_MB=1024 BENCH_BLOCK_KIB=64 BENCH_CORPUS=1024` (realistic) `./scripts/bench-rapidgzip.sh` and `./scripts/bench-klauspost.sh`; default 64 MiB mixed both.
- [ ] Update `BENCHMARKS.md`, commit: `bench: record rapidgzip gap closure results`.
