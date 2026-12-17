# Auto-tuning ChunkSize — Design

Status: approved approach (supersedes the open questions in
`2026-12-17-chunk-size-autotune-options.md`).

## Intent and why

Remove the fixed 1 MiB `ChunkSize` default on the parallel seekable path so
8-worker decode uses the measured 4 MiB optimum (2190 -> 2687 MB/s on the
1024 MiB realistic fixture, +23%) and 16 workers use 2 MiB (3694 -> 4080 MB/s),
without regressing small streams, incompressible data, explicit overrides,
stream mode, or BGZF.

## Measurements that decided it

Local run, Apple M4 Max (16 cores), in-memory reader, 3 warm repeats, best MB/s:

- Realistic 1024 MiB, 64 KiB blocks: 8w peak 4 MiB (2687 vs 2190 at 1 MiB);
  16w peak 2 MiB (4080); 2w/4w climb through 4 MiB (781 / 1500).
- Text 256 MiB, 64 KiB blocks: 4 MiB best at every worker count
  (8w 3341 vs 2552 at 1 MiB; 16w 5015).
- Random 64 MiB, 64 KiB blocks: 512 KiB-2 MiB best; 4 MiB is ~half speed at
  8w (1179 vs 2319). Contradicts the "incompressible wants larger chunks"
  note for small total sizes; tail/chunk-count balance dominates there.
- Profiles: at 256 KiB/8w, candidate scanning is 38.9% of CPU and scheduler
  wakeups ~15%; at 2-4 MiB, inflate + `ReadAt` window copies dominate and
  scheduler overhead is ~2%.

Conclusion: optimum is driven by worker count (cost amortization), stream
size (tail balance), and compressibility (incompressible prefers <= 1 MiB).
The curve is flat near the optimum, so a deterministic policy from those
three inputs captures the gain; a timing-based cost model or closed feedback
loop is not justified (one sample is noisy, and the loop adds the scheduler
overhead the per-chunk-overhead plan removes).

## Decision

- **Approach:** worker/stream-size heuristic seed + compressibility cap from
  the already-decoded first chunk. No timing measurement, no online loop.
- **API:** `ChunkSize == 0` (the new `DefaultOptions()` value) means auto on
  the parallel seekable path. `WithChunkSize(n)` with `n > 0` always wins.
  No new public option.
- **First chunk:** probed at 512 KiB (or less at EOF) so a large seed does not
  decode 4 MiB of incompressible data before the cap applies.
- **Clamp:** `[256 KiB, 4 MiB]`. Size cap: `estUnc / (4 * workers)` when
  the stream size is known (4 chunks per worker minimum), where `estUnc` is
  the compressed file size divided by the first-chunk compression ratio.
  Four (not eight) matches the measurements: text 256 MiB / 16w -> 4 MiB
  (5015 MB/s peak), random 64 MiB / 8w -> 2 MiB (2319 MB/s peak, 4013 at
  16w with 1 MiB).
- **Unchanged:** `Workers: 1`, non-seekable stream mode (fixed 1 MiB),
  BGZF (block-bounded tasks), GZIDX v1 bytes, `MaxChunkRatio` and
  `maxPooledOutCap` guards.

### Policy

```
seed   = clamp(32 MiB / workers, 512 KiB, 4 MiB)   // 8w -> 4 MiB, 16w -> 2 MiB
target = seed
if ratioKnown && ratio >= 0.85 { target = min(target, 1 MiB) } // incompressible
if estUnc >= 0 { target = min(target, max(256 KiB, estUnc / (4 * workers))) }
target = clamp(target, 256 KiB, 4 MiB)
```

## Consequences and limits

- `parMaxOut` and the internal lookup/outHint use the maximum auto target
  (4 MiB) when auto is active so the bomb guard and buffer hint stay valid
  if the target changes after the first chunk.
- Changing the target after the first chunk is safe: the compressed grid step
  is recomputed from the new target in `resolveChunk`; index checkpoints are
  taken from confirmed chunk boundaries, so index bytes remain deterministic.
- The size cap under-shoots at 2 workers (4 MiB instead of the measured 8 MiB
  peak, ~6%); accepted to stay within the 4 MiB ceiling.
- Revisit only if real workloads show regimes the policy mispredicts.
