# Per-Chunk Overhead Layer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove the per-chunk fixed costs that dominate small-`ChunkSize` parallel decode, so 8-worker throughput at `ChunkSize=256 KiB`–`1 MiB` approaches the 4 MiB level (currently 1.17 / 2.17 / 2.71 GB/s at 256K / 1M / 4M).

**Architecture:** Four independent fixed-cost centers, measured from the 256 KiB 8-worker profile: (1) candidate header scanning (`checkDeflateHeader`+`checkDynamicHeader` = 29% of CPU), (2) goroutine wake/sleep per task (`pthread_cond_wait/signal` = 29%) plus a Go-channel scheduler hop per chunk, (3) chunk output buffer allocation/recycling (`getOutBuf` = 32% of allocated bytes at 256 KiB, 45% at 4 MiB) because the greedily-matched buffer pool and 1.5× hint overallocate, and (4) history-mark copies and window patching. Keep the existing adaptive grid, span format, and worker contract unchanged.

**Tech Stack:** Go 1.27, stdlib only (`bytes`, `encoding/binary`, `io`, `sort`, `sync`, `sync/atomic`).

**Spec:** `docs/superpowers/specs/2026-12-16-close-rapidgzip-gap-design.md` (section 3 and 4 continue to apply).

## Global Constraints

- No new third-party dependencies; root package `gzip`, module `github.com/W-Floyd/go-rapidgzip`.
- No public API/signature changes to `NewReader*`, `Reader`, `Index`, options, or GZIDX v1 bytes.
- Sentinel errors stay wrapped with `%w`; decoded bytes, CRC/ISIZE, and index checkpoints identical across workers and chunk sizes; index bytes deterministic across worker counts.
- `Workers: 1` stays on `seqDecoder`/`dictDecoder`; BGZF never uses spans (span ⇒ `ErrCorrupt`).
- Bounded pools (`maxPooledOutCap`, `maxPooledSpanCap`), no goroutine leaks, `go test ./... -race` and `go vet ./...` clean.
- Every optimization is kept only with benchmark evidence; record the sweep in `BENCHMARKS.md`.

## Measured Baseline (in-memory reader, 1024 MiB `realistic` fixture)

| ChunkSize | 1w | 4w | 8w |
| --- | ---: | ---: | ---: |
| 256 KiB | 475 | 593 | 1151 |
| 1 MiB | 474 | 1131 | 2089 |
| 4 MiB | 469 | 1424 | 2560 |

8-worker 256 KiB profile: `checkDeflateHeader`/`checkDynamicHeader` 29.1% (flat `bitSlice.peekBits` 6.9% + `readBits` 10.7% + `canonicalCodeCheck` 5.8% + `checkDeflateHeader` 7.9%), `pthread_cond_wait/signal` 29.2%, `huffmanBlock` 15.7%, `madvise` 15.2%, `byteWriter.literal` 7.8%, `huffSym` 7.6%. Allocs per run: 165 MB at 256 KiB vs 176 MB at 1 MiB vs 359 MB at 4 MiB, of which `getOutBuf` is 162 MB / 188 MB / 292 MB.

## Review Focus

1. **Candidate finder fast path** — the bit-scan fast path must accept every block that the current `checkDeflateHeader` accepts (including stored blocks whose LEN/NLEN starts at an unaligned bit) and reject the same random data; a false negative shifts a chunk to a later block (valid output, slower) and a false positive must still be rejected by `chunkUsable`.
2. **Scheduler liveness** — replacing the channel handoff with a lock-protected task queue must not lose wakeups, leak goroutines on Close/cancel, or hang when the queue is empty and the consumer stops calling `next()`.
3. **Output buffer pool sizing** — pooled buffers must never be handed out with a length aliasing another live chunk; returning a buffer with `len` beyond the decoded data, or growing past `maxPooledOutCap`, must not corrupt `chunk.out` or retain unbounded memory.
4. **History/taint slice reuse** — reusing `chunk.marks`, `taint`, and `spans` slices across tasks must not alias data still referenced by pending tasks or by `resolveChunk` after `releaseChunk`.
5. **Small-input and non-seekable regressions** — single-block inputs, `size == -1`, stored-only streams, and BGZF mode must not regress correctness or deadlock under tighter lookahead.

---

### Task 1: Candidate finder fast path (header scan)

**Files:**
- Modify: `finder.go`
- Test: `finder_test.go` (new)
- Modify: `bench_test.go` (add `BenchmarkFindCandidate`)

**Interfaces:**
- Consumes: existing `checkDeflateHeader(data []byte, pos int) bool`, `checkDynamicHeader(b *bitSlice) bool`, `canonicalCodeCheck(lengths []int, maxAllowed int) bool`, `findCandidateFrom(data []byte, relStart, relLimit int) (int, bool)`.
- Produces: `func scanHeaderFast(data []byte, pos int) bool` — a byte-aligned prefilter returning false whenever `checkDeflateHeader(data, pos)` would return false; `findCandidateFrom` calls `scanHeaderFast(data, pos)` before `checkDeflateHeader(data, pos)`.

Note: deflate block headers are bit-aligned, not byte-aligned; the prefilter must be sound for every bit position. A cheap sound filter: read the 3-bit header at `pos` (already needed), require `BFINAL == 0` and `BTYPE ∈ {0,2}` (existing logic), then for `BTYPE == 2` require that the first 14 bits of `NLIT/NDIST/NCLEN` are read with a single `peekBits(14)` and the header-cheap bounds check, and for `BTYPE == 0` check the two 16-bit words with one `peekBits`/two loads. The expensive `checkDynamicHeader` work (building the 7-bit pre-code table, canonical checks, decoding `nlit+ndist` code lengths) is what dominates; hoist the `bitSlice` bounds checks so the loop reads 8 bytes once per `pos` via `binary.LittleEndian.Uint64` and shifts, instead of calling `peekBits` (with its branch and re-load) per field.

- [ ] **Step 1: Write the failing test** in `finder_test.go`:

```go
func TestFindCandidateMatchesBitScan(t *testing.T) {
	// For every compressed stream in the differential corpus, compare
	// findCandidateFrom over a window against a reference loop calling
	// checkDeflateHeader at every bit position.
	for _, tc := range buildDifferentialCases(t) {
		def := tc.comp[10 : len(tc.comp)-8]
		if len(def) > 64<<10 {
			def = def[:64<<10]
		}
		limit := len(def) * 8
		for start := 0; start < limit; start += 8 {
			ref, refOK := -1, false
			for pos := start; pos < limit; pos++ {
				if checkDeflateHeader(def, pos) {
					ref, refOK = pos, true
					break
				}
			}
			got, gotOK := findCandidateFrom(def, start, limit)
			if refOK != gotOK || (refOK && ref != got) {
				t.Fatalf("%s start %d: findCandidateFrom=%d,%v reference=%d,%v", tc.name, start, got, gotOK, ref, refOK)
			}
		}
	}
}
```

- [ ] **Step 2: Run test to verify it passes against current code**

Run: `go test -run TestFindCandidateMatchesBitScan -count=1 .`
Expected: PASS (it pins current behavior before optimizing).

- [ ] **Step 3: Add `BenchmarkFindCandidate` to `bench_test.go`** — compress `makePayload(1, 8<<20)` with gzip, take the deflate payload, and in the loop call `findCandidateFrom(def, (len(def)*8)/2, len(def)*8)`; `b.SetBytes` is not needed.

- [ ] **Step 4: Record baseline**

Run: `go test -run '^$' -bench BenchmarkFindCandidate -benchmem -benchtime 1s -count 3 .`
Expected: record ns/op for later comparison.

- [ ] **Step 5: Rewrite `findCandidateFrom`'s scan loop to hoist the 64-bit load and reduce per-field work**

In `finder.go`, restructure `findCandidateFrom` to walk byte offsets: for each `byteIdx`, load `v := binary.LittleEndian.Uint64(data[byteIdx:])` once and test the (up to 8) bit offsets inside that byte using a helper `checkDeflateHeaderWord(v uint64, bit uint, tail []byte) bool` that derives the 3-bit header, the 14-bit dynamic header fields, and the stored LEN/NLEN directly from `v` by shifting. Fall back to the existing `checkDeflateHeader(data, pos)` when fewer than 8 bytes remain. The helper must preserve exact acceptance/rejection semantics; do not change `checkDeflateHeader`'s behavior.

- [ ] **Step 6: Run tests and benchmark**

Run: `go test -run 'TestFindCandidateMatchesBitScan|TestFinder' -count=1 . && go test -run '^$' -bench BenchmarkFindCandidate -benchmem -benchtime 1s -count 3 .`
Expected: tests PASS; ns/op measurably lower than Step 4 (keep only if >10% faster).

- [ ] **Step 7: Commit**

```bash
git add finder.go finder_test.go bench_test.go
git commit -m "finder: hoist per-bit header scan fields (measured gain)"
```

### Task 2: Lock-based task queue replacing channel handoff

**Files:**
- Modify: `parallel.go`
- Test: `parallel_test.go`

**Interfaces:**
- Consumes: `parTask`, `parDecoder.worker()`, `parDecoder.runTask(t *parTask, sc *decodeScratch)`, `scheduleAhead()`, `acquireChunk()`, `stop()`.
- Produces: `type taskQueue struct { mu sync.Mutex; cond *sync.Cond; tasks []*parTask; closed bool }` with `push(t *parTask) bool`, `pop() (*parTask, bool)`, `close()`. `parDecoder` replaces `chCh chan *parTask` with `queue taskQueue`; workers `pop()` and block on `cond.Wait()` when empty; `stop()` calls `queue.close()` and wakes all workers. The `parTask.done` channel stays for result signaling. Add `"time"` to `parallel_test.go`'s imports for the test below.

The profile attributes 29% of 256 KiB CPU to `pthread_cond_wait`/`signal` from Go channel wakeups between producer and workers. A single mutex+cond queue cuts per-task handoff from a channel send/receive pair (two runtime park/wake paths) to one lock and keeps tasks in a LIFO or FIFO slice; the consumer still waits on `done`.

- [ ] **Step 1: Write the failing test** in `parallel_test.go`:

```go
func TestTaskQueueCloseWakesWorkers(t *testing.T) {
	var q taskQueue
	q.init()
	done := make(chan struct{})
	go func() {
		_, ok := q.pop()
		if ok {
			t.Error("pop after close should return false")
		}
		close(done)
	}()
	time.Sleep(10 * time.Millisecond)
	q.close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pop did not wake after close")
	}
}
```

- [ ] **Step 2: Run test to verify it fails** (undefined `taskQueue`)

Run: `go test -run TestTaskQueueCloseWakesWorkers -count=1 .`
Expected: FAIL build, undefined `taskQueue`.

- [ ] **Step 3: Implement `taskQueue` in `parallel.go`**

```go
type taskQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	tasks  []*parTask
	closed bool
}
func (q *taskQueue) init()           { q.cond = sync.NewCond(&q.mu) }
func (q *taskQueue) push(t *parTask) bool
func (q *taskQueue) pop() (*parTask, bool)
func (q *taskQueue) close()
```

`push` appends under the lock and `cond.Signal()` when transitioning empty→non-empty, returning false if closed. `pop` waits while `len(tasks) == 0 && !closed`, returns `(nil, false)` when closed, otherwise pops the first task. Replace the `chCh <- t` send sites in `scheduleAhead`/`scheduleBGZF`/`next` with `d.queue.push(t)` and the worker loop with `pop()`.

- [ ] **Step 4: Run tests and benchmark**

Run: `go test -race -run 'TestTaskQueue|TestParallel|TestDifferential' -count=1 .`
Expected: PASS.
Run: `go test -run '^$' -bench 'BenchmarkFixtureFileDecode' -benchmem -benchtime 3x .`
Expected: 8w MB/s at default ChunkSize at least no lower than baseline (2.09 GB/s); keep only if improved or neutral.

- [ ] **Step 5: Commit**

```bash
git add parallel.go parallel_test.go
git commit -m "parallel: lock-based task queue to cut worker handoff cost"
```

### Task 3: Output buffer sizing and pool

**Files:**
- Modify: `markers.go`, `parallel.go`, `chunk.go`
- Test: `markers_test.go` (new), `parallel_test.go`

**Interfaces:**
- Consumes: `getOutBuf(n int) []byte`, `putOutBuf(b []byte)`, `byteWriter.ensureCap(extra int)`, `decodeScratch.outHint int`, `parDecoder.runTask`.
- Produces: `outHint` derived from the observed output ratio (`chunkSize + blockSlack`), not `1.5×ChunkSize + 64 KiB`; a small-buffer pool tier: buffers with `cap < 1<<20` tracked separately from large ones, and `getOutBuf` picks the best fit (smallest capacity ≥ n) rather than the first match. `putOutBuf` clamps stored capacity to the tier ceiling so a 4 MiB buffer isn't retained when a 1.5 MiB hint is asked for.

The 256 KiB profile shows `getOutBuf` allocating 162 MB/run for ~165 MB/run of output, and at 4 MiB, 292 MB for 359 MB of total alloc: pooled buffers are re-allocated when the hint grows with the adaptive ratio or when a buffer with cap > `maxPooledOutCap` is dropped. Two fixes: (a) set `outHint` from `d.opts.ChunkSize` with a conservative 1.25× slack capped by `d.maxOut` (the adaptive grid already targets uncompressed ChunkSize so 1.5× is mostly waste); (b) in `ensureCap`, request the new capacity via `getOutBuf(newCap)` rather than `make` (currently `ensureCap` uses `make` — `markers.go:130`), and return the old buffer before allocating so a worker never holds two.

- [ ] **Step 1: Write the failing test** in `markers_test.go`:

```go
func TestOutBufPoolReusesSmallerHint(t *testing.T) {
	b := getOutBuf(1 << 20)
	if cap(b) < 1<<20 {
		t.Fatalf("cap %d < 1 MiB", cap(b))
	}
	putOutBuf(b)
	b2 := getOutBuf(512 << 10)
	if cap(b2) == 0 {
		t.Fatal("expected reused buffer")
	}
	putOutBuf(b2)
}

func TestEnsureCapRecyclesIntoPool(t *testing.T) {
	bw := &byteWriter{out: getOutBuf(64 << 10), maxOut: 0}
	bw.out = append(bw.out, make([]byte, 60<<10)...)
	bw.ensureCap(1 << 20)
	if cap(bw.out) < 60<<10+1<<20 {
		t.Fatalf("cap %d too small", cap(bw.out))
	}
	if len(bw.out) != 60<<10 {
		t.Fatalf("len %d changed", len(bw.out))
	}
}
```

- [ ] **Step 2: Run tests to verify they fail/pass as expected**

Run: `go test -run 'TestOutBufPoolReusesSmallerHint|TestEnsureCapRecyclesIntoPool' -count=1 .`
Expected: `TestEnsureCapRecyclesIntoPool` passes; `TestOutBufPoolReusesSmallerHint` may pass if pool retains the buffer — if so, keep it as a guard and proceed to Step 3.

- [ ] **Step 3: Implement the hint and pool changes**

- In `parallel.go` `runTask`: `hint := d.opts.ChunkSize + d.opts.ChunkSize/4 + 64<<10`; clamp to `d.maxOut`.
- In `markers.go` `getOutBuf`: track two lists (`small` for `cap < 1<<20`, `large` otherwise) or scan for the smallest cap ≥ n within the current single list; keep total `outFree.bytes` bounded by `maxOutFreeBytes`.
- In `markers.go` `ensureCap`: allocate `nd := getOutBuf(newCap)` before `putOutBuf(b.out)`, append existing data, and assign `b.out = nd` (replacing the current `make` + `copy`).

- [ ] **Step 4: Run tests and benchmark**

Run: `go test -race -run 'TestOutBuf|TestEnsureCap|TestParallel|TestDifferential' -count=1 .`
Expected: PASS.
Run: `go test -run '^$' -bench 'BenchmarkFixtureFileDecode' -benchmem -benchtime 3x .`
Expected: lower B/op at 8w than baseline (155 MB/op recorded in `BENCHMARKS.md` sweep context) with throughput not lower; keep only if improved.

- [ ] **Step 5: Commit**

```bash
git add markers.go parallel.go chunk.go markers_test.go
git commit -m "parallel: tighter output hint and pool-recycled buffer growth"
```

### Task 4: Verification gate + sweep

**Files:**
- Modify: `differential_test.go` (extend matrix with `ChunkSize` 128 KiB and `ReadAhead` 1)
- Modify: `BENCHMARKS.md`

**Interfaces:**
- Consumes: `TestDifferentialMatrix`, `BenchmarkFixtureFileDecode`.
- Produces: updated `BENCHMARKS.md` ChunkSize sweep table and a longer differential matrix.

- [ ] **Step 1: Extend `TestDifferentialMatrix`** — add `128 << 10` to `chunkSizes` and a `WithReadAhead(1)` sub-case at workers 8.

- [ ] **Step 2: Run the full gate**

Run: `go test ./... -race && go vet ./...`
Expected: PASS clean.

- [ ] **Step 3: Run the ChunkSize sweep** on the 1024 MiB realistic fixture (same method as the existing sweep: in-memory reader, 3 warm repeats, best MB/s, ChunkSize 256K/512K/1M/2M/4M × workers 1/2/4/8) and append a new table to `BENCHMARKS.md` under a `## Per-chunk overhead results` heading.

- [ ] **Step 4: Commit**

```bash
git add differential_test.go BENCHMARKS.md
git commit -m "bench: record per-chunk overhead results"
```
