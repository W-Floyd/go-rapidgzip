# Auto-tuning ChunkSize — Options

## Intent and Why

`ChunkSize` is currently a fixed default (1 MiB, `options.go:60`) with a
caller override via `WithChunkSize`. The optimal value is not fixed: it depends
on the worker count, the CPU, and the stream's block density. Measured on
`/tmp/real1g.gz` (1024 MiB `realistic`, 64 KiB deflate flushes, in-memory
reader, Apple M4 Max, 3 warm repeats, best MB/s):

| ChunkSize | 4 workers | 8 workers | 16 workers |
| --- | ---: | ---: | ---: |
| 256 KiB | — | 1176 | 2757 (512 KiB) |
| 1 MiB | 1174 | 2176 | 3663 |
| 2 MiB | 1377 | 2426 | 4012 |
| 4 MiB | 1512 | 2691 | 3872 |
| 6 MiB | 1480 | 2545 | — |
| 8 MiB | 1506 | 2290 | 3549 |

- At 8 workers the fixed 1 MiB default leaves ~24% of the achievable
  throughput unused (2176 vs 2691 MB/s at 4 MiB).
- At 16 workers the peak shifts down to 2 MiB (4012 MB/s); 4 MiB and 8 MiB are
  worse. So a single larger constant does not fix it.
- Highly compressible data moves the peak the other way: 64 MiB of repeated
  text peaks at 4 MiB compressed input (8w 4328 vs 3118 MB/s at 1 MiB), and an
  incompressible 64 MiB random block is still slower at 256 KiB (8w 300 vs
  667 MB/s at 4 MiB) because per-chunk overhead dominates.
- Sequential (`Workers: 1`) ignores `ChunkSize` and is unaffected.

The tension is two-sided: larger chunks amortize per-chunk fixed cost
(candidate block-header scanning, output buffer allocation, task scheduling,
and tail/load imbalance at the end of the stream); smaller chunks shorten the
pipeline's startup latency, bound peak memory, and give the grid more points to
adapt when the compression ratio changes mid-stream.

This document lays out three approaches. None is chosen yet.

## Constraints (all approaches)

- No new third-party dependencies; root package stays `gzip`.
- No change to decoded bytes, CRC/ISIZE, or index determinism across workers;
  GZIDX v1 bytes unchanged.
- An explicit `WithChunkSize(n)` must always win over auto-tuning.
- `ChunkSize` is a **target uncompressed bytes** per chunk (the adaptive grid
  at `parallel.go:571` already converts between compressed grid spacing and
  uncompressed output); tuning adjusts that target, not the compressed step.
- `Workers: 1`, BGZF, and non-seekable stream mode (`stream.go:240`) keep their
  current behavior; auto-tuning is for the parallel seekable path.
- Tuning must respect the existing caps: `MaxChunkRatio` bomb guard
  (`parallel.go:187`), output-buffer pool cap (`maxPooledOutCap`), and bounded
  memory (each in-flight chunk holds a ~ChunkSize output buffer plus lookahead
  of `workers + readAhead + 1` tasks).

## Approach 1: Heuristic default

Pick a formula or small table evaluated once at reader creation, e.g.:

```
chunk = clamp(workBudget / workers, 512 KiB, 4 MiB)
```

with `workBudget` chosen so 8 workers → ~4 MiB and 16 workers → ~2 MiB (the
measured optima). Optionally adjust by detected input size if known.

- **Pros:** trivial, deterministic, zero per-stream measurement, easy to reason
  about and test; one table entry per worker count.
- **Cons:** does not measure anything, so it is calibrated to this machine and
  this fixture; a slower CPU with more per-chunk overhead would want larger
  chunks, highly compressible streams want larger chunks, incompressible streams
  want larger chunks too; wrong when the machine differs.
- **Compat:** fits in `DefaultOptions()` / `newParDecoder` as a default value
  before `WithChunkSize` override.
- **Risk:** low. Mostly a tuning question.

## Approach 2: One-shot cost model

Decode the first chunk (already decoded serially from the member start and used
to anchor the grid at `parallel.go:565`), measure:

- per-byte inflate cost `c1` (decode CPU per uncompressed byte),
- per-chunk fixed cost `c0` (candidate header scan + allocation + scheduling),
- block density (bytes per deflate block) from the block marks.

Then choose

```
chunk = clamp(sqrt(N * c0 / (W * c1)), 512 KiB, 4 MiB)
```

where `N` is the known stream size (or a rolling estimate), `W` the worker
count, and clamp the result by a per-worker memory budget. Re-evaluate once
after the first few chunks if the ratio changes sharply, or leave it fixed for
the stream.

- **Pros:** principled, bounded to a small number of samples, adapts to CPU and
  data; uses measurements the first chunk already produces at no extra cost.
- **Cons:** `c0` estimated from one chunk is noisy and depends on block density
  near the start of the stream; needs care to avoid a pathological first chunk
  (e.g. a single huge block) skewing the estimate; slightly more code in
  `newParDecoder`/`resolveChunk`.
- **Compat:** internal only; `WithChunkSize` short-circuits it.
- **Risk:** medium — must be guarded (sanitize measurements, clamp the
  resulting chunk) and covered by a test that injects synthetic timings.

## Approach 3: Closed-loop online tuner

While decoding, track per-chunk wall time and worker idle time from the
scheduler (`parDecoder` already knows when a task starts/finishes and how long
the consumer waits for `t.done`). Every K chunks (e.g. per member or every 32
chunks), nudge the target chunk size up or down (AIMD or hill-climb on
throughput) within the clamp range.

- **Pros:** adapts continuously to changing compression ratios and machine
  load; requires no prior calibration.
- **Cons:** the scheduler works `workers + readAhead + 1` chunks ahead, so any
  change only affects chunks after the lookahead window drains; tuning noise
  can cause oscillation; more state and concurrency-sensitive code in the
  scheduler; changing chunk boundaries mid-stream must remain index-deterministic
  (the grid positions are recorded from confirmed chunks, so this can hold, but
  needs the differential matrix to prove it).
- **Compat:** internal only.
- **Risk:** higher — feedback loop interacting with the adaptive grid and
  lookahead; needs careful tests for oscillation, no-gain states, and worker
  counts 2..16.

## Recommendation

Approach 2 (one-shot cost model from the first chunk, clamped), keeping
`WithChunkSize` as an explicit override. The measured curve is fairly flat near
the optimum, so one good initial guess captures most of the available gain
(24% at 8 workers on the fixture) without a feedback loop; Approach 3 can be
revisited if real-world streams show changing regimes where a one-shot estimate
is consistently wrong. Approach 1 alone is the cheapest but would need
recalibration per machine.

Note: the per-chunk overhead plan
(`docs/superpowers/plans/2026-12-17-per-chunk-overhead.md`: finder header scan,
task queue, output-buffer hint/pool) lowers `c0` and shifts the whole curve
upward, which makes the auto-tuner less sensitive to the exact chunk size and
should land before or alongside this work.

## Open Questions

1. Which approach (1, 2, or 3), and is a combined "heuristic seed + one-shot
   refine" acceptable?
2. Should auto-tuning also be exposed as an explicit option
   (`WithAutoChunkSize` or `ChunkSize: auto` sentinel) or remain the default
   when `WithChunkSize` is not specified?
3. Memory budget: should larger chunks be capped by total in-flight memory
   (`workers * ChunkSize`) rather than a fixed 4 MiB?
4. Non-seekable stream mode: leave fixed (currently 1 MiB), or size by worker
   count as well?
