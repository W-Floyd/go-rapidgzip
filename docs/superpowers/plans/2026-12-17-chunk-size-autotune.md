# ChunkSize Auto-tune Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `ChunkSize == 0` (the new default) auto-select a target from worker count, stream size, and first-chunk compressibility on the parallel seekable path; explicit `WithChunkSize(n)` wins.

**Architecture:** `DefaultOptions()` sets `ChunkSize: 0` (auto). `newParDecoder` keeps the probe size and the seed as separate fields; the first chunk always decodes at `autoChunkProbe` (512 KiB) when auto, then `resolveChunk` calls `resolveAutoChunk` with the measured ratio and stream size, updates `d.opts.ChunkSize` and `d.maxOut`, and the existing grid-step code uses the updated target. `parMaxOut` uses `autoChunkMax` (4 MiB) as the target when auto so the bomb guard floor and `outHint` stay valid across the change.

**Tech Stack:** Go 1.27, stdlib only.

**Spec:** `docs/superpowers/specs/2026-12-17-chunk-size-autotune-design.md`

## Global Constraints

- No new third-party dependencies; root package stays `gzip`.
- No change to decoded bytes, CRC/ISIZE, or index determinism across workers; GZIDX v1 bytes unchanged.
- `WithChunkSize(n)` for `n > 0` always wins over auto-tuning; no new public option.
- `ChunkSize` is a target uncompressed bytes per chunk; tuning adjusts that target, not the compressed step directly.
- `Workers: 1`, non-seekable stream mode (fixed 1 MiB), and BGZF keep their current behavior.
- Tuning respects `MaxChunkRatio` (`parMaxOut`) and `maxPooledOutCap`; auto target range is `[256 KiB, 4 MiB]`.
- `go test ./... -race` and `go vet ./...` stay clean.

## Review Focus

1. **Explicit override:** `WithChunkSize(512 << 10)` at 8 workers keeps 512 KiB for every chunk; auto never rewrites an explicit target.
2. **Incompressible stream:** a random stream at 8 workers lands at <= 1 MiB after the probe, and `MaxChunkRatio` bomb guard still caps output.
3. **Small stream / tail balance:** a 64 MiB stream at 8 workers caps at `estUnc/(4*8)` = 2 MiB; a tiny single-block stream decodes at the 256 KiB floor.
4. **Index determinism:** auto vs explicit targeted decodes of the same file produce identical index bytes per worker count.
5. **Non-seekable stream and BGZF:** stream mode stays at 1 MiB (does not inherit auto); BGZF still schedules one task per block.
6. **First-chunk probe:** an incompressible stream decodes only ~512 KiB before the cap applies, and the first chunk still anchors the grid correctly.

---

### Task 1: Pure policy function and auto sentinel

**Files:**
- Modify: `options.go`
- Modify: `parallel.go`
- Test: `parallel_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  - `DefaultOptions().ChunkSize == 0` means auto; doc comment updated on `Options.ChunkSize`.
  - `const autoChunkMin = 256 << 10`, `autoChunkMax = 4 << 20`, `autoChunkProbe = 512 << 10`.
  - `func resolveAutoChunk(workers int, estUnc int64, target int, ratio float64, ratioKnown bool) int` — pure policy, `estUnc` is uncompressed bytes or -1, `ratio` is compressed bytes per uncompressed byte.

- [ ] **Step 1: Write the failing test** in `parallel_test.go`:

```go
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test -run TestResolveAutoChunkPolicy .`
Expected: FAIL with undefined `resolveAutoChunk`.

- [ ] **Step 3: Implement**

In `options.go`: `DefaultOptions().ChunkSize = 0`; comment on `Options.ChunkSize`:
`ChunkSize is the target number of decompressed bytes decoded per speculative chunk. 0 selects an automatic target on the parallel seekable path; a positive value overrides it.`

In `parallel.go`:

```go
const (
	autoChunkMin   = 256 << 10
	autoChunkMax   = 4 << 20
	autoChunkProbe = 512 << 10
)

// resolveAutoChunk returns the target uncompressed bytes per chunk for an
// auto-tuned decoder. target <= 0 seeds from workers; ratio is the observed
// compressed bytes per uncompressed byte; estUnc is the estimated
// uncompressed stream size, or -1 when unknown.
func resolveAutoChunk(workers int, estUnc int64, target int, ratio float64, ratioKnown bool) int {
	if target <= 0 {
		target = (32 << 20) / max(workers, 1)
		if target < 512<<10 {
			target = 512 << 10
		}
		if target > autoChunkMax {
			target = autoChunkMax
		}
	}
	if ratioKnown && ratio >= 0.85 && target > 1<<20 {
		target = 1 << 20
	}
	if estUnc >= 0 {
		cap := int(estUnc / int64(max(4*workers, 1)))
		if cap < autoChunkMin {
			cap = autoChunkMin
		}
		if target > cap {
			target = cap
		}
	}
	if target < autoChunkMin {
		target = autoChunkMin
	}
	if target > autoChunkMax {
		target = autoChunkMax
	}
	return target
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test -run TestResolveAutoChunkPolicy .`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add options.go parallel.go parallel_test.go
git commit -m "autotune: auto ChunkSize sentinel and policy"
```

---

### Task 2: Wire auto into the parallel decoder

**Files:**
- Modify: `parallel.go`
- Modify: `stream.go`
- Test: `parallel_test.go`

**Interfaces:**
- Consumes: `resolveAutoChunk`, `autoChunkMin/Max/Probe` (Task 1).
- Produces:
  - `parDecoder` fields `autoChunk bool`.
  - `func (d *parDecoder) resolveAutoTarget(ratio float64)`: no-op unless `d.autoChunk`; computes `estUnc` from `d.size` and `ratio` (uncompressed = compressed * ratio when ratio is compressed-per-uncompressed, i.e. `int64(float64(d.size) * ratio * 8 / 8)`—use the measured `d.curBit-d.deflateBit` vs `d.curUnc-d.memberStart` directly), sets `d.opts.ChunkSize = resolveAutoChunk(...)` and `d.maxOut = parMaxOut(d.opts)`.

- [ ] **Step 1: Write the failing tests** in `parallel_test.go`:

```go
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
	if got := r.parallel.dec.opts.ChunkSize; got != 512<<10 {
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
	if got := r.parallel.dec.opts.ChunkSize; got > 1<<20 {
		t.Fatalf("incompressible target %d, want <= 1 MiB", got)
	}
	if got := r.parallel.dec.opts.ChunkSize; got < autoChunkMin {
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
	if r.parallel == nil || r.parallel.stream == nil {
		t.Skip("not using stream path")
	}
	if got := r.parallel.dec.opts.ChunkSize; got != 1<<20 {
		t.Fatalf("stream target %d, want 1 MiB", got)
	}
}
```

- [ ] **Step 2: Run tests to verify failure**

Run: `go test -run 'TestAutoChunkSize|TestStreamModeChunkSizeFixed' .`
Expected: FAIL (default currently 1 MiB; `r.parallel.dec` nil or target not resolved; explicit test may pass trivially at 1 MiB, incompressible fails).

- [ ] **Step 3: Implement wiring in `parallel.go` and `stream.go`**

In `newParDecoder`:
- `auto := opts.ChunkSize == 0`
- If `!auto` and `opts.ChunkSize < 0`: treat as default (1 MiB) — only `0` means auto.
- If `auto`: `opts.ChunkSize = resolveAutoChunk(workers, -1, 0, 0, false)` for sizing (`maxOut`, `outHint`, grid); `step := int64(autoChunkProbe)` unless `opts.ChunkSize < autoChunkProbe`; set `d.autoChunk = auto`.
- In `scheduleAhead` for `g == 0`: `t.targetOut = d.opts.ChunkSize`, but when `d.autoChunk` use `min(autoChunkProbe, d.opts.ChunkSize)`.
- In `acquireChunk`'s synchronous fallback for `!d.ratioInit`: same probe target when `d.autoChunk`.
- `parMaxOut`: when auto is active, pass options with `ChunkSize = autoChunkMax` (or compute `maxOut` with `max(opts.ChunkSize, autoChunkMax)`), keeping the 64 MiB floor.
- In `resolveChunk`, after computing `bits` and `unc` (compressed bits / uncompressed bytes of the member so far) and before the step computation:
  - call `d.resolveAutoTarget(bits, unc)` which sets `d.opts.ChunkSize` and `d.maxOut`.
  - `estUnc`: when `d.size >= 0`, `int64(float64(d.size-d.deflateBit/8) * float64(unc) / float64(max(bits,1)) * 8)` — equivalently compressed bytes in the remaining member divided by `ratio`, where `ratio = bits/8/unc`; implement as `comp := d.size - d.deflateBit/8; estUnc = int64(float64(comp) / (float64(bits) / 8 / float64(unc)))`. Guard division by zero.
- In `stream.go:245`: change default to fixed `1 << 20` (not `defOpts.ChunkSize`), and pass options with `ChunkSize = 1 << 20` and auto disabled to `newParDecoder` (add an unexported `autoDisabled` or set `opts.ChunkSize = 1<<20` before the call; since `newParDecoder` treats 0 as auto, set it explicitly).
- BGZF path is unaffected: `d.autoChunk` resolution is skipped when `d.bgzf`.

- [ ] **Step 4: Run tests to verify pass**

Run: `go test -run 'TestAutoChunkSize|TestStreamModeChunkSizeFixed|TestChunkSizingTargetsUncompressed|TestParallelEquivalence' .`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add parallel.go stream.go parallel_test.go
git commit -m "autotune: resolve chunk target from first chunk"
```

---

### Task 3: Differential coverage, docs, and benchmark

**Files:**
- Modify: `differential_test.go`
- Modify: `README.md`
- Modify: `BENCHMARKS.md`
- Test: `differential_test.go`

**Interfaces:**
- Consumes: auto default (`ChunkSize == 0`).
- Produces: matrix coverage for auto; README and benchmark records.

- [ ] **Step 1: Extend `TestDifferentialMatrix`**

Add an auto case: for each `(case, workers)`, decode without `WithChunkSize`
and assert equality with `tc.want`; keep the explicit chunk sizes. Also add
auto to `TestDifferentialIndexDeterminism` for workers 2, 4, 8 and assert the
index bytes equal the workers=1 explicit index.

- [ ] **Step 2: Run the matrix**

Run: `go test -run 'TestDifferentialMatrix|TestDifferentialIndexDeterminism' -race .`
Expected: PASS.

- [ ] **Step 3: Update `README.md`**

Change the `WithChunkSize(n)` row default from `1 MiB` to
`auto (256 KiB-4 MiB)` and note: 0 selects an automatic target from workers,
stream size, and compressibility; a positive value overrides it. Adjust the
bomb-guard sentence to say `MaxChunkRatio*ChunkSize` uses the resolved
target (4 MiB cap when auto).

- [ ] **Step 4: Benchmark the auto default**

On `/tmp/real1g.gz` (in-memory reader, 3 warm repeats, best MB/s), measure
auto vs explicit 1 MiB and 4 MiB at 2/4/8/16 workers using a throwaway
harness (removed after). Verify 8-worker auto is >= +15% over 1 MiB (expect
~2687 vs 2190 MB/s). Append the table to `BENCHMARKS.md` under
`## ChunkSize auto-tune results` with a one-line conclusion.

- [ ] **Step 5: Run the full gate**

Run: `go test ./... -race && go vet ./...`
Expected: all PASS.

- [ ] **Step 6: Commit**

```bash
git add differential_test.go README.md BENCHMARKS.md
git commit -m "autotune: differential coverage, docs, and benchmark"
```
