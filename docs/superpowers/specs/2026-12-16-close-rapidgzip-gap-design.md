# Closing the Gap with rapidgzip — Design

## Intent and Why

On the 1 GiB `realistic` fixture (64 KiB deflate flushes, 355 MB compressed,
Mac M4 Max, Go 1.27.4), go-rapidgzip is slower than rapidgzip 0.16.2:

| path | go-rapidgzip | rapidgzip | gap |
| --- | ---: | ---: | ---: |
| library 1 worker | ~490 MB/s | ~528 MB/s | 1.08× |
| library 8 workers | ~2140 MB/s | ~3784 MB/s | 1.77× |
| CLI 1 worker | ~437 MB/s | ~567 MB/s | 1.30× |
| CLI 8 workers | ~1901 MB/s | ~3569 MB/s | 1.88× |

Profiling shows the gap is CPU work, not I/O:

- In-memory input gives 2225 MB/s at 8 workers vs 2137 MB/s from a file (~4%).
- The parallel path burns ~1.84× the CPU per output byte vs the sequential path:
  chunks decode into a `[]uint16` symbol/marker buffer (`markerBuffer`), then
  `finalizeOutput`/`resolveChunk` copy every symbol into a byte buffer (~2.5 GB
  allocations per 1 GB output, measured with `go test -memprofile`).
- `getOutBuf` adds ~530 MB allocations per 1 GB, `bitReader.byteAt`'s per-task
  64 KiB buffer ~72 MB, and `findCandidate` ~25 MB; `findCandidate` itself is
  ~12% of CPU.
- Chunk size is a *compressed* grid spacing (`ChunkSize` bytes of compressed
  input), so on the realistic fixture each chunk decodes to ~3.3 MiB rather
  than the intended ~1 MiB.
- The inflater core has ~2× headroom: `klauspost/compress` decodes the 8 MiB
  single-thread fixture at ~1055 MB/s vs our ~490 MB/s.

The goal is to close both the single-thread and parallel-scaling gaps on the
existing benchmark fixture and beat rapidgzip at equal worker counts.

## Goals

1. Byte-native parallel chunk decode: worker output is bytes plus a tiny list
   of window-marker spans, no `[]uint16` symbol buffer in the normal path.
2. Reduce per-chunk and per-read allocations so steady-state parallel decode
   reuses pooled buffers and scratch memory.
3. Make chunk sizing follow the requested *uncompressed* target and remove
   redundant speculative work / candidate-finding overhead.
4. Speed up the shared inflater core (Huffman decode, match copy) for both
   sequential and parallel paths.
5. Gate every step on correctness (existing tests + race + differential fuzz)
   and on reproducible benchmark numbers from `scripts/bench-rapidgzip.sh`
   and `scripts/bench-klauspost.sh`.

Success targets on the 1 GiB realistic fixture (library, CRC on):

- 1 worker ≥ rapidgzip (~530 MB/s) and clearly above `klauspost/compress` at
  8 MiB (target ~800–1000 MB/s if the core work lands).
- 8 workers ≥ rapidgzip (~3780 MB/s) or, if that is out of reach, a clear
  scaling factor ≥ 7× over our 1-worker result with CLI ≥ rapidgzip.
- No regression against stdlib compatibility, index byte-compatibility, or
  `klauspost/*` numbers on the 64 MiB fixture.

## Non-Goals

- No new third-party dependencies; the root module stays dependency-free.
- No public API/signature changes to `NewReader*`, `Reader`, `Index`, options,
  or the GZIDX v1 on-disk format.
- No change to supported formats (gzip, concatenated members, BGZF, multistream
  controls).
- Not trying to beat `klauspost/compress` on single-thread if it conflicts with
  completion of 1–4; it remains a reference, not a target.

## Constraints

- Root package is `gzip`, module `github.com/W-Floyd/go-rapidgzip`; stdlib only.
- Sentinel errors (`ErrHeader`, `ErrChecksum`, `ErrCorrupt`, `ErrTooLarge`,
  etc.) stay wrapped with `%w`.
- Decoded bytes, CRC32/ISIZE verification, and index checkpoints must match
  the sequential/stdlib path for every input, worker count, and chunk size.
- Index building remains deterministic: identical bytes for the same input,
  `IndexSpacing`, and `WindowSize` regardless of worker count.
- Bounded memory: read-ahead window and chunk pools stay bounded; no goroutine
  leaks on Close/error paths (tested with `-race` and leak checks).
- All behaviour changes pass `go test ./... -race`, `go vet ./...`.

## Approaches Considered

1. **Byte-native parallel chunks + pool/alloc fixes (chosen first)** — workers
   decode directly into pooled `[]byte` output and record window references as
   sparse spans (`outOffset, windowOffset, length`); resolve patches only those
   spans from the confirmed history and computes CRC in the worker where
   possible. Removes the uint16 marker buffer and second full pass. Trades a
   little complexity in marker-span propagation inside `copyMatch` for ~1.8×
   less worker CPU and big allocation savings.
2. **Chunk-size/scheduling/finder tuning (chosen second)** — make chunks target
   uncompressed size using an adaptive compressed-grid spacing from observed
   ratios, reuse scratch buffers for `findCandidate`/`bitReader`, and cut
   redundant scans/speculative decodes. Low risk, directly improves load
   balance and removes ~10% overhead, but alone cannot close the gap.
3. **Inflater core rewrite/optimization (chosen third)** — faster Huffman
   lookup (larger table / combined literal-length-distance decode), table-driven
   length/dist base+extra, branch-light 64-bit refill, faster match copies.
   Largest single-thread gain and lifts both paths, but more risk to
   correctness so it comes after the parallel restructuring and needs strong
   differential testing.

Rejected: switching to `klauspost/compress` internally (violates the
dependency-free constraint and defeats the library's purpose); raising default
worker count (not a real speedup; benchmarks compare equal workers).

## Design

### 1. Byte-native chunks (`chunk.go`, `markers.go`, `inflate.go`, `parallel.go`)

Replace the symbol path for parallel chunks with:

- `chunk.out []byte` — decoded bytes from a pooled buffer (`getOutBuf`).
- `chunk.spans []markerSpan` — sparse list of window references:
  `type markerSpan struct { dst, win, length int }` where `dst` is an output
  offset in `chunk.out`, `win` is an index into the 32 KiB preceding-window
  coordinate space (same semantics as today's `markerBase + n - dist`), and
  `length` is the run of bytes copied from the preceding window. Sorted,
  non-overlapping, merged on adjacency.
- During decode, cross-boundary match prefixes append/merge a span and fill
  destination bytes with placeholder zeroes (or any value); internal matches
  whose source range overlaps an existing span translate and merge the
  overlapping sub-spans into the destination range. Matches fully inside the
  chunk copy bytes directly with the existing overlap doubling behavior.
- `chunk.finalizeOutput`: worker computes CRC32 over bytes if the span list is
  empty (or leaves CRC to resolve when spans exist, since patching changes
  bytes). Resolve applies the confirmed `d.hist` window to each span (validating
  window bounds exactly as `applyWindow` does today, returning `ErrCorrupt` on
  unresolved markers), then computes/combines CRC.
- Marker-free chunks remain zero-patch; CRC done in worker as today.
- Keep the `markerBuffer` type only if still needed by the sequential or
  indexed paths; otherwise delete after all callers migrate. Sequential decode
  already writes bytes through `dictDecoder`, so marker mode exists only for
  speculative chunks. Indexed decode uses `rec` symbol recording separately —
  leave that path untouched.
- BGZF chunks never reference a previous block (existing rule); a span in BGZF
  mode is `ErrCorrupt` as today.

### 2. Allocation and buffer pooling (`markers.go`, `parallel.go`, `inflate.go`, `finder.go`)

- Pool `chunk` structs and span slices alongside the existing out-buffer pool;
  free-list per worker where possible to avoid lock traffic; return all
  buffers on `Close`/error/cancel.
- `bitReader`: allocate the 64 KiB read buffer once per worker/task and reuse
  it across chunks (pass a scratch buffer into `decodeSegment`), so the
  sequential and parallel paths allocate at most one buffer per worker.
- `findCandidate`: reuse a caller-supplied scratch buffer instead of allocating
  4 KiB + lookahead per window; avoid rescanning regions already known to be
  interior to a confirmed block when possible.
- `updateHist`/`windowAt`: avoid reallocating `d.hist` when it already has
  capacity (today it grows to `histMax` and stays; verify no per-chunk alloc)
  and avoid copying a full 32 KiB window unless a chunk actually has spans
  (`windowAt` is only needed for checkpoints).

### 3. Chunk sizing and scheduling (`parallel.go`, `options.go`)

- Keep `ChunkSize` as the documented target *uncompressed* bytes per chunk
  (default 1 MiB), matching rapidgzip semantics.
- Maintain an adaptive compressed grid step derived from the observed
  compression ratio (compressed bytes consumed per uncompressed bytes emitted,
  seeded from the first confirmed chunk, clamped to [16 KiB, 4 MiB]) so
  scheduling stays in compressed offsets while chunks target `ChunkSize`
  output bytes.
- Task stop condition becomes "stop at the first deflate block boundary where
  emitted output ≥ target" (bounded by the existing `maxOut` bomb guard); grid
  lookup/booking continues to use confirmed bit positions.
- Scheduling: keep lookahead bounded but ensure a worker is never idle waiting
  for the next task when future compressed data exists; cancel skipped tasks
  promptly; do not re-queue a task that is already completed and usable at the
  confirmed bit position.
- Tune defaults only after measurement (sweep `ChunkSize` 256 KiB, 512 KiB,
  1 MiB, 2 MiB, 4 MiB at 1/2/4/8 workers; record results in `BENCHMARKS.md`).

### 4. Inflater core performance (`inflate.go`)

- Decode literals and matches directly into the byte output path (shared by
  sequential dict and parallel byte-native mode) with span emission only for
  cross-window matches.
- Table-driven length/distance base+extra lookup instead of the current switch
  chain; check a previous experiment: a naive table lookup regressed 512→484
  MB/s, so require benchmark evidence before keeping each change.
- Huffman decode: evaluate a larger root table (12–13 bits) or two-symbol /
  combined literal+match fast path, keeping the existing two-level link table
  for long codes. Only keep changes that measurably raise single-thread MB/s.
- Refill: single 64-bit 4-byte refill per symbol group where safe; keep exact
  EOF/truncation error behavior (`io.ErrUnexpectedEOF`).
- Match copy: word-at-a-time copy for short matches and the standard overlap
  doubling for long ones; benchmark before/after on both the 8 MiB mixed and
  1 GiB realistic fixtures.

### 5. Verification and benchmarking gate

- Correctness tests added as each change lands:
  - Differential test decoding generated corpora (text, mixed, realistic,
    random, stored-block, fixed/dynamic, concatenated members, BGZF) across
    worker counts (1, 2, 4, 8) and chunk sizes, comparing bytes, CRC, and
    member boundaries to `compress/gzip`.
  - Span-patching focused tests: chunk start inside a long match, repeated
    overlapping copies from a span, span merging/splitting, spans at member
    end, unresolved marker error.
  - Buffer-lifetime test: `ReadBuffer` slices stay valid until next call; pool
    buffers are not mutated while caller holds them.
  - Index determinism across worker counts and sparse/dense window modes.
- Benchmark evidence (record in `BENCHMARKS.md` via existing scripts):
  - `BENCH_SIZE_MB=1024 BENCH_BLOCK_KIB=64 BENCH_CORPUS=realistic ./scripts/bench-rapidgzip.sh`
  - `BENCH_SIZE_MB=1024 BENCH_BLOCK_KIB=64 BENCH_CORPUS=realistic ./scripts/bench-klauspost.sh`
  - default 64 MiB mixed comparisons for both.
- Acceptance: no correctness failures; 8-worker and 1-worker library MB/s
  compared to rapidgzip at the same workers; CLI numbers from `rgz decode -p N`.

## Decisions Made During Design Review

- **Binding performance gate:** matching or beating rapidgzip at 8 workers is
the primary gate; the inflater-core work is on the critical path, not an
optional stretch. Single-thread target remains ~800–1000 MB/s. Acceptance is
recorded from `scripts/bench-rapidgzip.sh` on the M4 Max; no CI performance
gate is added, and benchmark changes must be reproducible with the existing
scripts on any machine.
- **Sequential path:** `Workers: 1` stays on the `seqDecoder`/`dictDecoder`
path; it benefits from the shared inflater-core optimizations (Huffman decode,
length/dist tables, match copy, refill) but does not move to span-based chunks.
- **Index compatibility:** index checkpoints depend only on `IndexSpacing`,
`WindowSize`, and confirmed member/block boundaries, never on chunk break
positions. Existing committed fixtures and GZIDX bytes stay byte-identical
for the same options; chunk sizing may change freely as long as index output
and decoded bytes are unchanged across worker counts.
- **Streaming path:** `newStreamDecoder` keeps a compressed-size-based
read-ahead block granularity (derived from `ChunkSize` with a compressed floor)
so the bounded memory cap stays unchanged; the adaptive compressed grid works
with `size == -1` using observed ratios from confirmed chunks.
- **CRC ownership:** a chunk with no window spans computes CRC32 in the worker;
a chunk with spans defers CRC to `resolveChunk` after patching, then combines
as today. This is accepted as residual serial cost.
- **`ReadBuffer` contract:** the returned slice stays valid until the next
`Read`, `ReadBuffer`, or `Close` call on that reader (unchanged); pools never
reuse a buffer that has been handed to the caller until that next call.
- **Pool caps:** every pool is bounded by bytes (existing `maxPooledOutCap`
applies to output; span/scratch pools get analogous caps) and allocations
exceeding a cap are simply not pooled (normal allocation fallback), keeping
memory bounded under bomb inputs and high expansion ratios.
- **BGZF and high-expansion guard:** span mode is never used for BGZF blocks
(they cannot reference a preceding block); `MaxChunkRatio`/`ErrTooLarge`
bomb checks remain enforced per chunk.

## What Is Left to the Builder

Exact span propagation data structure and merge algorithm, pool ownership and
release points, adaptive grid formula and clamps, Huffman table geometry, and
the order of individual benchmarked micro-optimizations. The plan should spell
out file-by-file interfaces, tests, and commit points for these.
