# PLAN: go-rapidgzip — Parallel Gzip Decode + Random Access in Idiomatic Go

## 1. Goal & Non-Goals

**Goal:** A small, performant, idiomatic Go library that decodes *arbitrary* gzip files (RFC 1952) in parallel across cores without requiring the producer to use BGZF/bgzip framing. Provide fast random access via a seek index compatible with `indexed_gzip`'s on-disk format (read + write), and an in-memory seek cache with parallel prefetch analogous to `rapidgzip`.

**Non-goals:**
- Gzip encoding / compression.
- Bit-for-bit reimplementation of `rapidgzip`'s C++ internals or its full dependency stack (ISA-L, zlib, SIMD).
- Full `rapidgzip` CLI parity (line counting, trace formats, etc.). A small developer/test CLI is in scope (see §3.9).
- Seeking in non-seekable streams beyond what sequential decoding supports.
- Writable/BGZF-specific optimizations are a fast path (see §3.8), not required for correctness.

**Success criteria:**
- Decode of a single large gzip member (GNU gzip output, non-BGZF) scales with `GOMAXPROCS` noticeably above single-threaded decode.
- Single-thread path remains competitive with `compress/gzip` (within reasonable factor) and does not regress for small inputs.
- Random `ReadAt` on an indexed file does not decompress from offset 0 each time; with prefetch it runs in parallel.
- Index files written are byte-compatible with `indexed_gzip` v1 (`GZIDX`, version 1, little-endian) and can be loaded from ones `indexed_gzip`/`rapidgzip` wrote.
- All behavior covered by targeted, invariant-based tests with `-race` clean.

---

## 2. Source Architecture Study

### 2.1 `indexed_gzip` (pauldmccarthy)

`indexed_gzip` is a Cython wrapper around a modified zlib `zran` random-access example (`indexed_gzip/zran.c`, `indexed_gzip/zran.h`).

**Model:**
- Index = ordered list of **seek points** (checkpoints). Each point maps:
  - `cmp_offset`: byte offset in the compressed stream; the first *full* byte belonging to the restart point (u64).
  - `uncmp_offset`: byte offset into the uncompressed stream (u64).
  - `bits`: 0–7, the bit offset of the restart point relative to the byte before `cmp_offset`. Verified in `zran.c:_zran_init_zlib_inflate`: if `bits > 0`, seek to `cmp_offset - 1`, read byte `b`, and call `inflatePrime(strm, bits, b >> (8 - bits))`; zlib then reads bytes from `cmp_offset` onward. In deflate's LSB-first stream this means the checkpoint starts after the low `8-bits` bits of byte `cmp_offset-1` are consumed; our bit reader initializes its accumulator with `b >> (8 - bits)` (the high `bits` bits of the preceding byte) and then reads full bytes starting at `cmp_offset`. When our encoder emits a checkpoint, it records `cmp_offset` as the first full byte after the accumulator and `bits` as the leftover bit count. `bits == 0` means the block starts at byte `cmp_offset`. zran's own checkpoints usually have `bits == 0`, but rapidgzip writes arbitrary values.
  - Optional 32 KiB **window**: the last `window_size` bytes of uncompressed data preceding `uncmp_offset`, used to initialize inflate via `inflateSetDictionary` so decompression can start at a deflate block boundary.
- Defaults: `spacing = 1 MiB` of uncompressed output between points (configurable; Python default in `IndexedGzipFile` is 1 MiB, some callers use 4 MiB), `window_size = 32768` (must be ≥ 32768), `spacing > window_size`.
- On-disk index format (`zran_export_index`/`zran_import_index`):
  - Magic `GZIDX` (5 bytes), version `1` (1 byte), flags (1 byte, unused).
  - `compressed_size` (uint64), `uncompressed_size` (uint64), `spacing` (uint32), `window_size` (uint32), `npoints` (uint32), all little-endian in practice (code has a TODO about explicit endianness).
  - Then `npoints` entries of: `cmp_offset` (u64), `uncmp_offset` (u64), `bits` (u8), `data_flag` (u8).
  - Then, for every point with `data_flag == 1`, `window_size` bytes of window data (in point order).
  - Points with no window occur at gzip member boundaries (independent inflate state) and sometimes the final point.
  - Note: `rapidgzip`'s `IndexFileFormat.hpp` documents this exact layout, plus a version-0 quirk (flag absent, all but first points have windows) and extensions for line offsets (`GZTOOL`) — not needed for v1 compatibility but parser should reject unknown versions gracefully.
- **Seeking:** Find greatest point with `uncmp_offset <= target`; seek compressed stream to `cmp_offset - (bits > 0)`; start raw inflate (`window = -32768`); prime `bits` bits from `b >> (8 - bits)` if nonzero; if point has a window, feed `inflateSetDictionary(window_data, window_size)`; if at a member boundary (no window), the point already points at the member's first deflate byte and inflate starts fresh; skip `uncmp_offset..target` bytes; then inflate forward. `zran` validates gzip CRC/ISIZE while inflating from a stream start (`point == NULL`) and can build points on demand (`ZRAN_AUTO_BUILD`), inserting a point every `spacing` uncompressed bytes at deflate block boundaries with the previous 32 KiB sliding window (`_zran_add_point` copies the preceding `window_size` bytes from the ring buffer, wrapping when `data_offset < window_size`).
- **Window semantics:** stored window bytes are the `window_size` bytes of uncompressed output immediately preceding `uncmp_offset`, in chronological (oldest→newest) order, exactly what `inflateSetDictionary` consumes. Stream-start points have `data == NULL` (no window). `zran_import_index` sets `ZRAN_SKIP_CRC_CHECK`, so random access from an imported index does not validate member CRCs unless the whole member is decoded.
- **Threading:** `indexed_gzip` is single-threaded; `rapidgzip` builds on this index format for parallel decode.

### 2.2 `rapidgzip` (mxmlnkn)

C++ header library (`librapidarchive/src/rapidgzip/`) with several key pieces:

1. **`GzipBlockFinder`**: Finds candidate deflate block start offsets in the compressed stream. Without a valid block map this is a *guessing* process: partition the compressed file at `spacing` (default chunk size 4 MiB compressed, min 128 KiB) boundaries, then search nearby for a valid deflate block start using:
   - Check stored-block headers (`Uncompressed` finder) — cheap false-positive filter; verify with the deflate decoder.
   - Dynamic Huffman precode checks (`DynamicHuffman` finder, `checkPrecode` in `deflate.hpp`) to reject impossible starts quickly.
   - BGZF fast path (`blockfinder/Bgzf`): parse extra subfield (`BC`) to get exact block size, no guessing.
   The finder stores confirmed exact block offsets and *guessed* offsets on the spacing grid for parallel work partitioning.

2. **Speculative parallel inflate with marker symbols:**
   - Because compressed blocks can reference a 32 KiB back-reference window from preceding data, a worker starting at a guessed/confirmed block offset may lack the true window. `rapidgzip`'s custom deflate decoder uses a 16-bit output buffer (`uint16_t`) where bytes that cannot be resolved yet are replaced by **marker symbols** (`>= MAX_WINDOW_SIZE` encoding a window index, `MarkerReplacement.hpp`). Literals are stored directly (0..255), back-references that fall inside the newly decoded data are copied normally, and references before the chunk start become markers pointing into the unknown preceding window.
   - Once the true previous window is known (propagated sequentially from the start, or from imported index checkpoints), a post-processing pass (`DecodedData::applyWindow` / `replaceMarkerBytes`) replaces markers with actual window bytes in parallel. If the chunk turns out to have no markers (typical after the first 32 KiB), the 16-bit buffer can be downcast to bytes (`containsMarkers` tracking, `cleanUnmarkedData`).
   - Chunks are split into subchunks at ~`splitChunkSize` (default 4 MiB decoded, min 128 KiB) so each subchunk becomes an index/seek point and window carrier.

3. **Window propagation & chunk fetcher (`GzipChunkFetcher`, `BlockFetcher`, `WindowMap`):**
   - Blocks are decoded **speculatively in parallel** by a thread pool. Each completed chunk yields decoded data (possibly with markers), a window at its end, and sets of used window symbols (for sparse window compression).
   - A sequential **orchestrator** (`processNextChunk`) walks blocks in order: takes the previous chunk's window, calls `applyWindow` (often posted back to the thread pool as a high-priority parallel job), records exact compressed/decoded offsets in `BlockMap`, inserts confirmed offsets into `BlockFinder`, and stores the chunk's own window in `WindowMap` for the next chunk. This is the critical serial path, kept cheap; if the index already has windows, propagation can be skipped (chunks decode directly with their known window and can be fully parallel).
   - `ChunkData::Configuration`: `splitChunkSize`, `maxDecompressedChunkSize` (preemptive stop to guard decompression bombs; default 20× chunk size), `windowSparsity` (store only used window symbols compressed, or full 32 KiB window), `windowCompressionType`, `crc32Enabled`.
   - **Seek/read:** `BlockMap` maps decoded offset → block offset + block index; `BlockFetcher` cache combined with a prefetching strategy (`FetchingStrategy`: sequential, multi-stream, etc. — core in `core/BlockFetcher.hpp`) fetches chunks ahead of the reader, with an LRU-like cache. `ParallelGzipReader` exposes `read`, `seek`, `tell`, `size`, `blockOffsets`, `importIndex`, `exportIndex`, and can also stream without an index (non-seekable input via `SinglePassFileReader`).
   - **Decoders:** custom fast Huffman decoder (`huffman/HuffmanCoding*`, LUT cached, ~330–360 MB/s single-thread) with optional marker support; can also fall back to zlib or ISA-L when a full 32 KiB window is known at chunk start (no markers needed) — this is why indexed decode is faster. Also supports multi-stream gzip and skips null padding.
   - **Block splitting:** boundaries are chosen at gzip deflate block boundaries (so index points are valid restart points) and, when possible, near the desired decoded chunk size or at gzip member boundaries (window unnecessary).

### 2.3 `pgzip` (klauspost)

Go reference for concurrency/API idioms:
- `Reader` is a drop-in for `compress/gzip.Reader`; `NewReader`, `NewReaderN(r, blockSize, blocks)` controlling readahead blocks; `Multistream(bool)`, `Reset(io.Reader)`, `Read`, `WriteTo`, `Close`.
- Decompression is *still single-threaded inflate*; concurrency only comes from reading ahead on a goroutine pipeline and overlapping CRC32 calculation + writer I/O. This confirms pgzip does **not** parallelize inflate itself — our differentiator is true parallel block decoding.
- Useful patterns to borrow: pooled block buffers (`blockPool chan []byte`), `WriteTo` fast path, `Multistream` semantics, clear error taxonomy (`ErrHeader`, `ErrChecksum`), `Reader.Reset`, atomic flags, careful shutdown (`killReadAhead`) and buffer return to pool.
- Note: pgzip wraps `github.com/klauspost/compress/flate` in newer versions; we rely only on stdlib `compress/flate` or our own decoder to keep dependencies minimal.

---

## 3. Design for Go

### 3.1 Package layout

Single root package `gzip`, module `github.com/W-Floyd/go-rapidgzip`:

```
go-rapidgzip/
  doc.go          // package docs
  errors.go       // ErrHeader/ErrChecksum + index/seek/options sentinels
  gzip.go         // Reader, NewReader/NewReaderWithOptions, header parse, Read, Close, Reset, WriteTo, multistream
  options.go      // Options, DefaultOptions, With* functional options
  index.go        // Index, Point, FindPoint
  gzidx.go        // GZIDX v1 read/write, Validate, Clone, Bytes, WriteFile/ReadIndexFile
  indexed.go      // member-header ReaderAt parser, indexedDecoder (index capture + restart), BuildIndex*, NewReaderAt, SetIndex, Index(), ReadAt, Seek, Tell
  inflate.go      // custom RFC1951 inflater: bitReader, LUT huffmanDecoder, dictDecoder, stored/fixed/dynamic blocks, optional symbolRecorder hook
  finder.go       // candidate deflate block header search
  markers.go      // uint16 marker buffer, copyMatch, applyWindow, pooling
  chunk.go        // speculative chunk decode (decodeSegment)
  cache.go        // LRU + single-flight decoded-chunk cache, decodeIndexChunk
  parallel.go     // parDecoder worker pool, grid scheduling, ordered assembly, CRC/ISIZE
  cmd/rgz/main.go // developer/test CLI
  *_test.go       // differential vs compress/gzip, inflater, indexed access, determinism, parallel, fuzz, benchmarks, examples
```

Keep `Index` types in root package to keep the API small; no separate subpackage.

### 3.2 Public API

```go
package gzip // drop-in replacement for compress/gzip (same package-level API surface)

// Required compress/gzip parity surface:
//   type Header struct { Comment, Extra, Name, ModTime, OS, ... } // same fields as stdlib
//   type Reader struct { Header Header; ... }
//   var ErrHeader = errors.New("gzip: invalid header")
//   var ErrChecksum = errors.New("gzip: invalid checksum")
//   func NewReader(r io.Reader) (*Reader, error)                 // exact stdlib signature
//   func (z *Reader) Close() error
//   func (z *Reader) Multistream(ok bool)
//   func (z *Reader) Reset(r io.Reader) error
//   func (z *Reader) Read(p []byte) (n int, err error)
//   func (z *Reader) WriteTo(w io.Writer) (n int64, err error) // stdlib gzip.Reader also implements io.WriterTo

// Extended (parallel + random access) constructors/methods live alongside, not replacing stdlib ones:
func NewReaderWithOptions(r io.Reader, opts ...Option) (*Reader, error)
func NewReaderAt(r io.ReaderAt, size int64, opts ...Option) (*Reader, error) // enables Seek/ReadAt

// Options functional options with With* constructors:
// WithWorkers(n), WithChunkSize(bytes), WithMaxChunkRatio(r), WithReadAhead(n),
// WithWindowSize(n), WithIndexSpacing(n), WithCacheSize(n), WithVerifyCRC(bool),
// WithMultistream(bool), WithIndex(*Index), WithKeepIndex(bool)

type Reader struct { /* ... */ }
func (r *Reader) Read(p []byte) (int, error)
func (r *Reader) ReadAt(p []byte, off int64) (int, error) // requires io.ReaderAt/Seek
func (r *Reader) Seek(offset int64, whence int) (int64, error)
func (r *Reader) Tell() int64
func (r *Reader) WriteTo(w io.Writer) (int64, error)
func (r *Reader) Close() error
func (r *Reader) Multistream(bool)
func (r *Reader) Index() (*Index, error)   // snapshot of index built/imported
func (r *Reader) SetIndex(ix *Index) error

type Index struct { /* magic/version, compressed/uncompressed sizes, spacing, windowSize, points */ }
func (ix *Index) WriteTo(w io.Writer) (int64, error) // GZIDX v1 (deterministic byte output)
func (ix *Index) WriteFile(path string) error        // convenience atomic write (temp + rename)
func ReadIndex(r io.Reader) (*Index, error)
func ReadIndexFile(path string) (*Index, error)
func (ix *Index) FindPoint(off int64) (*Point, bool)
func (ix *Index) Validate(compressedSize, uncompressedSize int64) error
func BuildIndex(r io.ReaderAt, size int64, opts Options) (*Index, error)
func BuildIndexReader(r io.Reader, opts Options) (*Index, error) // streaming source; needs no size up front
```

**Index generation / reuse contract:**
- Consumers can build an index once for any gzip file and persist it for later reuse:
  1. `ix, err := BuildIndex(f, size, opts)` (or `BuildIndexReader(r, opts)` for non-seekable sources), then `ix.WriteTo(w)` / `ix.WriteFile(path)`; reload with `ReadIndex`/`ReadIndexFile`.
  2. From a decoding `Reader`: pass `WithKeepIndex(true)`; as the reader streams (sequential, parallel, or random-access) it records confirmed deflate-block checkpoints + 32 KiB windows; `r.Index()` returns the current snapshot at any time (partial progress during streaming; complete after EOF); `r.Index()` can then be written with `WriteTo`/`WriteFile`.
  3. On a new open: `NewReaderAt(f, size, WithIndex(ix))` or `r.SetIndex(ix)` (validates `compressed_size`/`uncompressed_size` match when nonzero; rejects mismatched or corrupt indexes with `ErrIndexMismatch`/`ErrIndexCorrupt`) enables immediate `Seek`/`ReadAt` without re-decoding prefix.
- Index content rules:
  - Checkpoints are emitted only at deflate block boundaries with exact `cmp_offset`/`bits` (not approximated); windows contain the preceding `windowSize` uncompressed bytes, validated to match file's sizes.
  - Determinism: same input + same `IndexSpacing`/`WindowSize` produces identical index bytes regardless of workers/chunking/decoding path (workers=1 vs N, sequential vs parallel, with/without existing index).
  - Spacing is a floor, not exactness guarantee: checkpoints are placed at the first block/member boundary at or after the spacing target (matching zran behavior). At least one point at offset 0 (no window, member start); member boundaries get windowless points; empty/uncompressed files produce a valid minimal index (single start point).
  - `Index()` during streaming returns a consistent snapshot (safe copy or immutable append-only view); after `Close` without EOF, only confirmed points are present.
  - Index serialization is `GZIDX` v1 little-endian, byte-compatible with `indexed_gzip`; unknown greater versions rejected with a clear error (`ErrUnsupportedIndexVersion`), truncated/oversized/unsorted point tables rejected (`ErrIndexCorrupt`).
- Lifecycle helpers: `Index.Clone()`, `Index.Bytes() ([]byte, error)`, `ReadIndexBytes([]byte)`, and size/offset accessors (`CompressedSize()`, `UncompressedSize()`, `PointCount()`).
- `rapidgzip --index-file`-style flows are documented as ~10-line consumer examples.

- **Drop-in stdlib `compress/gzip` compatibility (hard requirement):**
  - Layout is a root package named `gzip` so consumers can swap the import path (`import gzip ".../go-rapidgzip"` or module replace) and keep `gzip.NewReader(r)`, `gzip.Header`, `z.Multistream`, `z.Reset`, etc. unchanged.
  - Package name `gzip`; `NewReader(io.Reader) (*Reader, error)` keeps the exact stdlib signature (no varargs, no extra options). Parallelism/options are **on by default** for `NewReader` (sensible defaults: `Workers=GOMAXPROCS(0)`, `Multistream=true`, `VerifyCRC=true`), so existing code swapping the import gets faster transparently. Extended knobs use separate constructors (`NewReaderWithOptions`, `NewReaderAt`) or functional options where return type stays `*Reader`.
  - `Reader` must behave identically to stdlib for all standard usage: exported `Header` field with same struct fields/semantics (`Comment`, `Extra`, `Name`, `ModTime`, `OS`, plus stdlib's `ModTime` handling), `Multistream(bool)` (default true, settable before/after reads per stdlib semantics), `Reset(io.Reader) error` (resets state, allowing reuse without allocation; must return reader to initial state as stdlib does), `Read`, `Close` (idempotent, returns nil after EOF per stdlib), `WriteTo` (ensures parity of byte output and handles multistream), and `ErrHeader`/`ErrChecksum` values with identical text/semantics (`errors.Is` compatible).
  - Header/trailer semantics must match stdlib exactly: RFC1952 flags/reserved bits behavior, extra field parsing (including subfields length validation), Name/Comment Latin-1 rules, FHCRC check, default `ModTime` zero behavior, concatenated member handling with trailing zero padding, error taxonomy on truncated/corrupt data (return `io.ErrUnexpectedEOF` vs `ErrChecksum` vs `ErrHeader` the same way). For `io.ReaderAt`/paths that have no stdlib equivalent, we define behavior but must not break stdlib expectations.
  - Test strategy: a compile-time API compatibility file (`compat_test.go`) asserting `var _ io.Reader = (*Reader)(nil)`, `var _ io.WriterTo = (*Reader)(nil)`, `var _ io.Closer = (*Reader)(nil)`, field types of `Header`/`Reader.Header`, and function signatures via type assignment (`var _ func(io.Reader) (*Reader, error) = NewReader` etc.). Plus a differential test suite running identical inputs/errors/read chunking patterns through stdlib `compress/gzip` and our Reader and asserting identical bytes, error identities/text, Header contents, and observable state; plus `go vet`/example compile tests.
  - Do not change error strings: use exactly the stdlib `ErrHeader`/`ErrChecksum` definitions and wrap/copy behavior so `errors.Is` and string comparisons remain valid.

Design choices:
- Start by mirroring `compress/gzip` interface (`NewReader(io.Reader)`, `Header`, `Multistream`, `Read`, `Close`, `Reset`) so callers can swap it in. For seeking, accept `io.ReaderAt` via a separate constructor or detect `io.ReaderAt+io.Seeker` on the `io.Reader` value (e.g., `*os.File`), exposing `ReadAt`/`Seek`. `NewReaderAt` makes the requirement explicit and gets the size up front.
- For buffering generic `io.Reader`, wrap in a `bufio.Reader`; non-seekable inputs use the sequential streaming path.
- Options pattern: functional options `WithX(...)` where `NewReader` stays exact stdlib signature; extended constructor `NewReaderWithOptions(r, opts...)`; internal config struct. `DefaultOptions()` available for `BuildIndex`/CLI.
- **Read path with an existing index:** `NewReaderAt(r, size, WithIndex(ix))`/`SetIndex` validates the index against the file sizes (`ErrIndexMismatch`), then `Seek`/`ReadAt` locate the nearest confirmed checkpoint via `FindPoint`, seek compressed data, initialize the decoder window with the checkpoint's stored `windowSize` bytes (or fresh member start when windowless), skip to the requested offset, and decode forward; when reading sequentially past the indexed region, continue decoding and (if `KeepIndex`) append newly confirmed checkpoints so the index remains exportable. Never silently fall back to scanning from offset 0 when a valid index point exists; fall back only for offsets before the first point / on corrupt index (which must error per contract above).
- **Index generation from a Reader:** `BuildIndex`/`BuildIndexReader` are thin wrappers around the sequential decode engine with index capture enabled (`WithKeepIndex(true)` + `WithIndexSpacing`), guaranteeing one checkpoint-placement implementation and byte-identical output with streaming capture. During parallel decode, checkpoints are derived solely from confirmed chunk boundaries + propagated windows so worker scheduling cannot change the resulting points.
- Error values matching `compress/gzip` and index safety: `ErrHeader`, `ErrChecksum`, `ErrTooLarge` (chunk blowup), `ErrNotSeekable`, `ErrNoIndex`, `ErrIndexMismatch` (file size/format disagreement), `ErrIndexCorrupt` (malformed/truncated/unsorted index data), `ErrUnsupportedIndexVersion`; all wrapped with `%w`.
- Concurrency safety: document `Reader` not safe for concurrent `Read`/`Seek`; `ReadAt` safe for concurrent use if underlying `ReaderAt` is.

### 3.3 Decoding engine strategy

Stdlib `compress/flate` does **not** expose a way to start inflate at an arbitrary deflate block boundary mid-stream, nor extract/restart with a dictionary, and it cannot produce marker-symbol output. Therefore we need a custom deflate decoder to enable true parallel decode and indexed restart.

Implementation options considered:
1. **Write our own minimal deflate decoder** in Go with restart-at-block support and optional 16-bit marker buffer: RFC 1951 fixed/dynamic Huffman, 32 KiB sliding window, stored blocks. Structure: a raw deflate block decoder starting at `(bitOffset)` with an optional 32 KiB preset window and a max output limit, returning bytes (or marker buffer), #bits consumed, end-of-block/stream flags, and final window + any gzip footer info.
2. **Fork/adapt `compress/flate` internals** (BSD license) into an internal package and extend with restart/markers: `dictDecoder` with `histSize = 1<<15`, `huffmanDecoder` with chunked 5-bit LUT, fast `decompress` loop. Adapting to accept preset history, output `[]byte` or `[]uint16` marker buffer, stop at block boundaries and report bit offset, restart from arbitrary bit offset, and enforce max output.
3. Hybrid: clean interface `inflateBlock(src bitReader, dst output, window...)`; simple implementation first, later optimized LUT.

**Chosen approach:** an internal decoder in `inflate.go` modeled on `compress/flate`'s algorithm (LUT `huffmanDecoder`, dict/window copy), augmented with restart + markers + limits. A pure byte-output mode serves sequential decode; marker mode is only used for speculative chunks. Sequential single-thread decode uses the same internal decoder so behavior/errors match between paths, with tests against `compress/gzip`.

**Marker scheme in Go:**
- rapidgzip's marker buffer is `[]uint16`: values `0..255` are literals; values `256..32767` are invalid (error "Cannot replace unknown 2 B code!"); values `>= MAX_WINDOW_SIZE` (32768) up to `32768 + windowSize - 1` (max 65535) are window markers, mapped by `MapMarkers` as `window[value - 32768]`. A match that copies a marker copies the marker value at its shifted position, so markers propagate automatically through overlaps. Marker indices point into the previous 32 KiB window (a back-reference distance `d` from chunk start with `d <= 32768` corresponds to window index `32768 - d` if the window is full; for shorter windows at stream start, distances are always ≤ bytes already available, so no markers are needed). A `[]uint16` buffer costs 2× memory per speculative chunk but is simple and correct; most chunks end up marker-free and can be downcast to `[]byte` after applying the window (`containsMarkers` tracking). Pool buffers per worker; the temporary 2× memory cost is acceptable for speculative chunks, while sequential/known-window decode goes directly to `[]byte`.

**Chunk splitting:**
- Chunk boundaries are initially determined in the compressed domain (uncompressed size unknown before decode): partition the compressed file at `ChunkSize` spacing and search forward/backward for a valid deflate block start. Using compressed spacing gives variable decoded sizes; rapidgzip uses compressed chunk size ~4 MiB and max decompressed chunk 20× = 80 MiB. During decode, if a chunk exceeds `MaxChunkRatio * ChunkSize` decoded bytes, stop preemptively at a deflate block boundary and mark the chunk (next chunk starts there). For index building, also emit checkpoints every `IndexSpacing` decoded bytes at deflate block boundaries, storing the last 32 KiB window.
- Finder heuristics (candidate starts without full decode; verification happens by actually decoding the chunk):
  - Stored block (`BTYPE=00`): 5-byte alignment check (`BFINAL`/`BTYPE` bits + skip to byte align + `LEN`/`NLEN` complement). Cheap.
  - Dynamic block (`BTYPE=10`): parse `HLIT`/`HDIST`/`HCLEN` and precode code lengths, requiring a valid precode (strong filter; a random position has tiny probability of passing). Reject final blocks (`BFINAL=1`) as candidate starts.
  - Fixed block (`BTYPE=01`): no header validation possible (any bits decode as fixed Huffman symbols), so candidates require decode verification: decode the block until EOB or error; accept only if the decoder reaches a plausible boundary / matches the next known boundary. Also verify chunk end by continuing decode: if a chunk starting at a candidate decodes N blocks and reaches either the next candidate boundary or gzip footer, it is valid; boundary matches when both sides agree (`end bit offset == next start bit offset`).
  - Gzip member start search: validate start by decoding forward and comparing footer CRC/ISIZE.
  - BGZF (`BC` extra subfield `BSIZE`) bypasses the finder (see §3.8).

**Decoding layers:**
1. **Sequential decode + index build:** header/multistream handling, block-boundary tracking, rolling 32 KiB window, checkpoint emission, GZIDX read/write. This delivers indexed random access: each `ReadAt` starts from the nearest checkpoint window and inflates independently; parallel reads do not need the speculative marker machinery.
2. **Parallel decode without an index:** block finder + speculative chunks + marker resolution + window propagation, ordered streaming output.
3. **Cached/prefetched random access:** LRU cache + prefetcher, concurrent `ReadAt`, tuning/benchmarks, optimized Huffman fast path, sparse window compression, BGZF fast path.
4. **Optional:** fuller `rapidgzip` CLI parity (line counting, trace formats); the developer CLI (§3.9) is not a parity goal.

### 3.4 Index building during sequential decode

Sequential decode naturally sees every deflate block boundary and member boundary:
- As we decode, at each deflate block end, track current uncompressed offset and bit position, and maintain a rolling 32 KiB window buffer of last decoded bytes.
- Emit checkpoint when `uncompressedOffset - lastCheckpoint >= spacing`, choosing a deflate block boundary (or member boundary with no window). Store exact `cmpOffsetInBits` (byte offset + bit offset).
- At gzip member boundaries: emit point with `window = nil` (no window needed) at the next member's first deflate block offset (after header). A point at the start of a stream has no window; points with empty windows are stored at stream boundaries.
- `compressed_size` and `uncompressed_size` are set at the end.

### 3.5 Speculative parallel decode pipeline

Architecture:
1. **Input:** `io.ReaderAt` + size (seekable inputs; non-seekable inputs use sequential decode). A shared buffered reader abstraction could be added later for parallel streaming from non-seekable sources.
2. **Block/partition finder:** produces ordered work items `{compressedOffsetBits, partitionIndex}` on grid spacing `ChunkSize` (compressed bytes), refined by searching ±range for candidate valid deflate block starts. Confirmed offsets are inserted as chunks complete.
3. **Worker pool:** `workers` goroutines pull work items, read a compressed byte range lazily with a bitreader over a file window, and decode from the start candidate until a deflate block boundary past the chunk target or compressed budget. Each chunk reports its exact end boundary; the block finder + BlockMap reconcile overlapping guesses. A chunk crossing a member boundary records stream-end/footer info.
4. **Ordered assembly (`processNextChunk`):**
   - A sequential goroutine receives completed chunks in start-offset order and needs the previous chunk's final 32 KiB window.
   - If the chunk has markers, replace them using the prior window (`applyWindow`), compute CRC32 over final bytes when verification is enabled, and extract the chunk's final window.
   - Assign the exact decoded offset; register subchunk boundaries/windows in the window map; make the chunk available to the consumer in order via a bounded channel/buffer of `ReadAhead` chunks.
   - Unknown-window chunks are decoded ahead speculatively while earlier chunks resolve; the pipeline keeps workers busy even with long LZ distances.
5. **CRC/member footer:** the gzip trailer (CRC32 + ISIZE) lands at stream end and is verified per member. Chunks crossing member boundaries handle header/footer bytes (compressed offsets jump over headers/footers; footer validated after inflating the final block). The decoder result records `streamEnd` bit offset, expected CRC/ISIZE, and next header parse location; workers report member boundaries and footer checksums, and the sequential assembler verifies them.
6. **Backpressure/cancellation:** bounded queues; `Close` cancels context, workers stop, buffers are pooled. Errors propagate and are returned once; subsequent Reads return the same error (or `io.EOF`).
7. **Guardrails:** stop decoding a chunk past `MaxChunkRatio * ChunkSize` decoded bytes and fail with `ErrTooLarge`; bounded queues (`ReadAhead`), context cancellation on `Close`, worker error propagation, no goroutine leaks. Scheduler reuses completed tasks whose start matches the confirmed boundary; `parMaxOut` floors the per-chunk bomb guard at 64 MiB so large single deflate blocks do not trip `ErrTooLarge`.

### 3.6 Random access with index

Given `Index` + `io.ReaderAt`:
- `ReadAt(p, off)`: binary search checkpoints for greatest `uncmpOffset <= off` (index points must be sorted and validated). Start inflate at the point:
  - Seek compressed reader to `cmpOffset`; initialize the bit reader per §2.1 (`bits > 0`: prime with high `bits` bits of byte `cmpOffset-1`, then read from `cmpOffset`).
  - If the point has a window: initialize the decoder window with the stored `windowSize` bytes (the 32 KiB immediately preceding the checkpoint, chronological order).
  - Else (member boundary): parse the gzip header at the point offset (the point's compressed offset points at the member's first deflate block).
  - Inflate forward, discarding `off - point.uncmpOffset` bytes, then copy into `p`.
  - Handle crossing member boundaries and next gzip headers; CRC validation only happens if the whole member is decoded. For random access from imported indexes, CRC is not validated (matching `indexed_gzip`'s `ZRAN_SKIP_CRC_CHECK`).
- **Cache & prefetch:** LRU cache of decoded chunks keyed by checkpoint/chunk offset (with single-flight deduplication), plus a prefetcher that decodes the next checkpoint chunk asynchronously when `Workers > 1`. Cache stores decoded chunks (and windows); size bounded by `CacheSize`. Close releases resources.
- Concurrent `ReadAt` safe: callers may issue concurrent `ReadAt` calls; shared cache access is synchronized and per-chunk decoding is deduplicated via single-flight. Fall back to direct decoding (`openDecoderAt`) on gaps between indexed chunks.

### 3.7 Bit reader & restart mechanics

- `bitReader` over a window of compressed bytes with absolute bit position; supports `readBits`, `peek`, `alignToByte`, `seekBit`, and lazy refill from `io.ReaderAt` for chunk spans (limit reads to the chunk's compressed range; avoid huge reads).
- Deflate block decode function:
  ```go
  type inflateResult struct {
      // output bytes or marker buffer
      bitPos      int64 // absolute bit offset after block/stream end
      atBlockEnd  bool
      atStreamEnd bool // deflate final block ended (next are footer bytes)
      err         error
  }
  func inflateBlock(br *bitReader, hw *window, out *decoderOutput, maxOut int) (...)
  ```
- For parallel chunks, start bit position may be mid-byte. Use the verified GZIDX convention (§2.1): if `bits > 0`, the restart point starts after the low `8-bits` bits of byte `cmp_offset-1`; the bit reader initializes its accumulator with `b >> (8-bits)` (the high `bits` bits of the preceding byte) and then reads full bytes starting at `cmp_offset` in deflate LSB-first order. When emitting checkpoints, record `cmp_offset` as the first full byte after the accumulator and `bits` as the leftover bit count.

### 3.8 BGZF fast path (optional)

- Detect gzip extra field `BC` (BGZF) and parse each block's `BSIZE`; random access to block boundaries is trivial without a finder. Reuse the same chunk/window machinery: every BGZF block is a standalone gzip member with `FLG.FEXTRA`, so windows are empty at each boundary. Parallel decode of BGZF blocks trivially scales and an index can be built by scanning headers. Add as optimization + tests.

### 3.9 Developer/test CLI (`cmd/rgz`)

A minimal CLI is useful for manual verification, differential testing against `gzip`/`rapidgzip`, and exercising real files during development (not a full CLI parity goal):

```
rgz decode [-p workers] [-o out] <in.gz>         # stream to stdout/file; default workers=GOMAXPROCS
rgz cat [-p workers] <in.gz>                     # alias of decode to stdout
rgz index [-spacing N] [-o in.gzidx] <in.gz>     # build + write index; or -o - to stdout
rgz read [-p workers] [-i in.gzidx] -offset N -size M <in.gz>  # indexed random-access read
rgz info <in.gz> [in.gzidx]                      # print header sizes, point count, spacing, window size
rgz bench [-p workers] <in.gz>                   # quick MB/s + timing vs sequential (dev helper)
```

- Implemented in `cmd/rgz/main.go` using only the public library API (so it doubles as an API usage example and compiles in CI with `go build ./...`).
- Supports `-p 1` vs `-p N` to compare sequential/parallel outputs (`cmp`), `-no-crc` to disable CRC verification, `-multistream=false` option mirror, and `-index` load/save on `decode`/`read` so the index generate/reuse workflow is manually testable end-to-end against real GNU gzip files and indexed_gzip/rapidgzip-produced indexes.
- CLI output/exit codes contract: errors to stderr, non-zero exit on corruption/mismatch/truncation; `decode` is deterministic (byte-identical output across `-p` values).
- Kept tiny (single `main.go`, no external deps, flag package).

---

## 4. Testing Plan

Tests are written alongside implementation, with invariant-based assertions.

### 4.1 Fixtures & generators
- `_test.go` helpers generating deterministic pseudo-random + compressible data with `compress/gzip` at multiple levels (`NoCompression`, `BestSpeed`, `DefaultCompression`, `BestCompression`, `HuffmanOnly`), sizes: 0, 1, 31, 32, 1023, 32 KiB exact, 32 KiB±1, 1 MiB, 4+ MiB, with padding/multistream concatenations, with gzip header fields (Name, Comment, Extra, ModTime, OS), with FHCRC flag (crafted header), and stored-block-heavy data.
- Checked-in small golden files: generated with GNU gzip and Python `indexed_gzip` if available; plus hand-crafted GZIDX fixtures for parser tests. Include multi-member gzip, and a file with a deflate block spanning >32 KiB back-references (e.g., repeated random block separated by 40 KiB to force distance > chunk boundary).
- Optional benchmark fixtures generated in-memory large (~64 MiB) compressed data (base64-like with few backrefs, and repetitive with long distances).

### 4.2 Unit tests
- **Header parser:** flags, extra subfields, name/comment (Latin-1 decoding), FHCRC validation, truncated headers, invalid magic/method, reserved flags → `ErrHeader`; multistream concatenation and trailing null padding behavior — match stdlib `compress/gzip` differential tests exactly (same error identity and bytes).
- **Stdlib drop-in compatibility:** compile-time API/signature/field assertions; differential matrix against stdlib `compress/gzip` for `NewReader`/`Read` (with varied read buffer sizes, including 1-byte reads), `WriteTo`, `Multistream(true/false)` toggled at different points, `Reset` reuse, `Close` idempotency, `Header` fields after each member, error identity/text (`errors.Is(err, ErrHeader)`, `ErrChecksum`, `io.ErrUnexpectedEOF`), trailing padding/garbage, and `go vet` clean swap example.
- **Bit reader:** bit order LSB-first, peek/consume across byte boundaries, alignment, fuzz against reference bit extraction.
- **Deflate decoder:** compare byte-for-byte + consumed bit length against `compress/flate` on generated streams; fixed/dynamic/stored blocks; invalid distance/code errors; max-output/protection; restart from every block boundary with stored window seeded from preceding 32 KiB; marker mode: verify replaced output equals reference and markers absent/present as expected by construction; test copying a match that overlaps marker positions.
- **Finder:** candidate validity/false positive; BGZF BC parsing; gzip header/skip padding; block boundary exactness (bits offset) against sequential decode ground truth.
- **Index format:** round-trip GZIDX write/read (fields, endianness, sorted points, no-window points, spacing constraints); truncated/corrupt/unknown version errors; golden byte fixture matching documented layout; compatibility test against received fixtures (optional integration test gated by env/build tag, otherwise golden hex).
- **Index generation/reuse lifecycle:**
  - `BuildIndex` on ReaderAt and `BuildIndexReader` on non-seekable stream produce identical indexes; write to `io.Writer`/file, read back, `WithIndex`/`SetIndex`, then verify `Seek`/`ReadAt` equals reference without decompressing from 0 (assert first decode starts at chosen checkpoint, via instrumentation/counter in test hook).
  - Streaming `Reader` with `WithKeepIndex`: `Index()` mid-stream returns only confirmed points and is a safe snapshot; after EOF returns a complete index whose serialization matches `BuildIndex` byte-for-byte (determinism invariant for same `IndexSpacing`/`WindowSize`, across worker counts 1..N and sequential/parallel paths).
  - Index mismatch rejection: wrong compressed/uncompressed size, unsorted/duplicate/out-of-range points, window count mismatch, truncated/extra bytes, unsupported version; clear wrapped errors (`ErrIndexMismatch`, `ErrIndexCorrupt`, `ErrUnsupportedIndexVersion`).
  - Empty file, single-member tiny file (no interior checkpoints), multistream files (windowless member-boundary points), files with no byte-aligned boundaries (nonzero `bits` round-trip), spacing < windowSize rejection.
  - Reuse across reopen: persisted index reloaded later gives identical `ReadAt` results and does not rebuild via full scan.
- **Index lookup:** `FindPoint` before first point, exact point, between points, beyond last, empty index; window semantics with `off` inside first 32 KiB of a point.
- **Seeking/Random access:** for generated files, compare `Read`, `ReadAt` at every/pseudo-random offsets and sizes (including across chunk/window/member boundaries, unaligned, 0-length, beyond EOF) against full decompression (`compress/gzip` reference). Invariant property tests with randomized offsets/seeds.
- **Parallel decoder equivalence:** for same file/options (`Workers` 1..N), output identical to stdlib reference and to single-worker; multistream; errors (corrupt CRC/ISIZE, truncated stream, invalid deflate) propagate consistently; no goroutine leaks (runtime.NumGoroutine check with retries, no extra dep), `-race` clean; Close mid-read cancels and releases buffers.
- **Backpressure & ordering:** slow writer (`WriteTo` / small reads), early `Close`, `io.Copy` via `WriteTo`, `Reset` reuse.
- **CLI (`cmd/rgz`):** build in CI (`go build ./...`); test `index`→`info`→`read`/`decode` roundtrip against library reference output, `-p 1` vs `-p N` byte-identical decode, index reuse starting at checkpoint, error exit codes on corrupt/mismatched files; optional manual/differential check against system `gzip`/`rapidgzip` when installed (skip if absent).
- **Fuzz targets:** header parser, finder candidate parse, GZIDX import parser, inflate restart (fuzz random bytes prefix slices vs stdlib errors, ensure no panics). Run short fuzz in CI/nightly; add seed corpus.

### 4.3 Integration/benchmark tests
- External compatibility: small fixture files created offline and committed; optional tests using system `gzip` if present (skip if missing). For GZIDX compatibility with `indexed_gzip`, provide a testdata fixture produced by it.
- Benchmarks: single-stream decode throughput (MB/s) vs `compress/gzip`; parallel speedup at 1/2/4/8 workers on 16–64 MiB compressible fixtures; indexed ReadAt throughput with/without prefetch; allocation counts (`testing.AllocsPerRun`/`-benchmem`). Reported via `go test -bench`, not hard CI assertions.
- Determinism: same inputs produce the same index point list regardless of worker count.

---

## 5. Key Risks & Decisions

- **Custom deflate decoder correctness & speed:** adapt well-tested Huffman/window logic from stdlib `compress/flate` (BSD-licensed, retain license header) and maintain exhaustive differential tests; keep marker machinery behind an output interface so the fast byte path stays tight.
- **Exact GZIDX bit/window semantics:** per `zran.c:_zran_init_zlib_inflate` / `_zran_add_point` (see §2.1): for `bits > 0`, seek to `cmp_offset - 1`, read byte `b`, prime `bits` via `inflatePrime(strm, bits, b >> (8 - bits))`; `cmp_offset` is the first full byte. The stored window is the preceding `window_size` bytes in chronological order fed via `inflateSetDictionary`; stream-boundary points have no window. Validate the GZIDX encoder/decoder byte-for-byte against a real `indexed_gzip`-generated fixture.
- **Parallel chunk boundary reconciliation:** chunks decoded speculatively are accepted only if the decoder cleanly ends at block boundaries and the sequential assembler confirms contiguous bit offsets; mismatches trigger finder retry or sequential decode of the region. Avoid silent corruption via strict boundary invariant + CRC/member checks.
- **Memory blowup:** `MaxChunkRatio` preemptive stop; pooled buffers; bounded queues; guard against decompression bombs.
- **Non-seekable input:** sequential streaming path; `BuildIndexReader` supports index generation from non-seekable streams. Parallel streaming without seeking would need a read-ahead buffer abstraction (rapidgzip's `SharedFileReader`/`SinglePassFileReader` equivalent) — documented limitation.
- **Index reuse contract:** public API provides index generation (`BuildIndex`/`BuildIndexReader`, streaming `WithKeepIndex`+`Index()`) and persistence/reload helpers (`WriteTo`/`WriteFile`/`ReadIndex`/`ReadIndexFile`), plus application at reader open (`WithIndex`/`SetIndex`). Determinism (same input → same index bytes) and validation against file sizes are non-negotiable; any change to checkpoint placement logic must keep `BuildIndex` and streaming capture producing byte-identical indexes.
- **Go `compress/flate` cannot restart mid-stream:** hence the custom decoder is on the critical path.

---

## 6. Reference Quick Map

- `indexed_gzip/indexed_gzip/zran.c`: `zran_init` (defaults/validation), `_zran_add_point` (checkpoint capture), `_zran_init_zlib_inflate` (window/bits usage), `zran_export_index` / `zran_import_index` (GZIDX v1 exact bytes), `zran_seek`/`zran_read` (seek semantics/CRC).
- `librapidarchive/src/rapidgzip/GzipBlockFinder.hpp`: partition guesses, confirmed offsets, BGZF.
- `.../rapidgzip/chunkdecoding/GzipChunk.hpp`: candidate decoding, chunk/subchunk splitting, window sparsity.
- `.../rapidgzip/MarkerReplacement.hpp`, `DecodedData.hpp`, `ChunkData.hpp`: 16-bit marker scheme, `applyWindow`, max chunk guard.
- `.../rapidgzip/GzipChunkFetcher.hpp`, `ParallelGzipReader.hpp`: ordered chunk processing, window propagation, cache/prefetch, seek/read, index export/import.
- `.../rapidgzip/IndexFileFormat.hpp`: documented GZIDX layout and extensions.
- `pgzip/gunzip.go`: Go API/idioms for `Reader`, read-ahead pipeline, `WriteTo`, `Multistream`, pooling, shutdown.
