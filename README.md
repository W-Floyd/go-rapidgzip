# go-rapidgzip

`go-rapidgzip` is a pure-Go reader for gzip files with **parallel decompression**
and **indexed random access**. It is a drop-in replacement for
`compress/gzip`'s `NewReader` and adds a GZIDX v1 index format (compatible
with `indexed_gzip` / `rapidgzip`) plus concurrent `ReadAt`/`Seek`.

```go
import gzip "github.com/W-Floyd/go-rapidgzip"

f, _ := os.Open("big.log.gz")
defer f.Close()

// Sequential decode, parallel by default.
r, err := gzip.NewReader(f)
if err != nil { return err }
defer r.Close()
_, err = io.Copy(os.Stdout, r)
```

## Options

`NewReaderWithOptions` (and the index/random-access constructors) accept
`Option`s. `0` selects the default; negative values, and a window below
32768, fail with `ErrInvalidOptions`.

| Option | Default | Meaning |
| --- | --- | --- |
| `WithWorkers(n)` | `GOMAXPROCS` | `1` forces sequential decoding; `0` means `GOMAXPROCS`. |
| `WithChunkSize(n)` | `auto (256 KiB-4 MiB)` | Target decompressed size of each speculative chunk. `0` selects an automatic target from workers, stream size, and compressibility; a positive value overrides it. |
| `WithMaxChunkRatio(n)` | `20` | Decompression-bomb guard (with a 64 MiB safety floor). |
| `WithReadAhead(n)` | `2*Workers` | Chunks prefetched ahead of the consumer; bounds decoded data held for a slow consumer. |
| `WithWindowSize(n)` | `32768` | LZ77 window recorded in index checkpoints. |
| `WithIndexSpacing(n)` | `1 MiB` | Uncompressed spacing of generated checkpoints. |
| `WithCacheSize(n)` | `64 MiB` | Byte budget of the decoded-chunk LRU cache. |
| `WithVerifyCRC(v)` | `true` | Verify gzip CRC32/ISIZE. |
| `WithMultistream(v)` | `true` | Decode concatenated gzip members. |
| `WithKeepIndex(v)` | `false` | Record confirmed checkpoints; export via `Reader.Index()`. |
| `WithIndex(ix)` | `nil` | Attach a preloaded index for random access. |
| `WithSparseWindows(v)` | `false` | Store each index window as only the bytes a decode from its point reads, when smaller (not readable by `indexed_gzip`). Deterministic; capture while reading needs an `io.ReaderAt` source. |
| `WithLiveCheckpoints(fn)` | `nil` | Call `fn(Checkpoint)` at each confirmed deflate block boundary. |
| `WithLiveCheckpointWindows(v)` | `true` | Fill `Checkpoint.Window`; turn off to skip the up-to-32 KiB copy per checkpoint. |
| `WithUnsafeDecode(v)` | `false` | Skip bounds checks in the inner decode loops (~5-10% faster single-threaded). Not about trusting input: the loops stay in range for any input; this drops the runtime's guard against a decoder bug. |

## Raw DEFLATE streams

`NewRawReader` / `NewRawReaderAt` decode a bare RFC 1951 DEFLATE stream
(no gzip header or trailer). CRC verification and multistream are disabled,
and trailing bytes after the final block are ignored; all other options
(workers, chunk size, index, live checkpoints) apply.

```go
// Streaming raw deflate (non-seekable source).
r, err := gzip.NewRawReader(flateStream, gzip.WithWorkers(4))
if err != nil { return err }
defer r.Close()
_, err = io.Copy(os.Stdout, r)

// Random-access raw deflate with an index.
r, err = gzip.NewRawReaderAt(ra, size, gzip.WithIndex(ix))
```

## Block and token parse

`ParseBlocks` parses a raw DEFLATE stream from any block boundary, given the
32 KiB of plain text before it (a `Checkpoint`'s bit and window will do),
into blocks that account for every bit: each `Block` keeps its header bits
as written (including the encoder's choice of code-length repeat codes), a
stored block's padding bits, and a Huffman block's tokens (literals,
matches, end-of-block; a length 258 written as code 284 plus 31 is marked).
`EmitBlock` writes a block back through a `BitWriter`, which can start
mid-byte, so parsing then emitting reproduces the stream byte for byte.

```go
w := gzip.NewBitWriter(nil, 0, uint(startBit&7))
end, trailing, n, err := gzip.ParseBlocks(ra, size, startBit, window,
    func(b *gzip.Block, plain []byte) error {
        return gzip.EmitBlock(w, b, plain) // b and plain are valid only here
    })
w.WriteBits(uint64(trailing), uint(n)) // bits after the final block
```

Single-threaded, it parses at 55-65% of the speed of decoding the same stream.

## Live checkpoints

`WithLiveCheckpoints` reports block boundaries in stream order on every
decode path, which lets a long-running consumer persist resumable
checkpoints without building a separate index pass. A checkpoint is never
ahead of the plain text: `Checkpoint.Uncompressed` is at most the bytes the
Reader has returned, counting those of the call the callback runs in. Each `Checkpoint` carries the compressed bit offset,
the uncompressed offset, and (when non-zero) a copy of the 32 KiB window
preceding that offset.

```go
r, err := gzip.NewReaderWithOptions(f, gzip.WithLiveCheckpoints(func(c gzip.Checkpoint) {
    // c.CompressedBit, c.Uncompressed, c.Window are safe to retain/append.
    save(c)
}))
```

## Random access

```go
f, _ := os.Open("big.log.gz")
st, _ := f.Stat()

// Build an index once (or load an existing .gzidx file).
ix, err := gzip.BuildIndex(f, st.Size(), gzip.WithIndexSpacing(1<<20))
if err != nil { return err }
if err := ix.WriteFile("big.log.gz.gzidx"); err != nil { return err }

// Concurrent random access; the decoded-chunk LRU cache deduplicates decodes.
r, err := gzip.NewReaderAt(f, st.Size(), gzip.WithIndex(ix))
if err != nil { return err }
defer r.Close()

var wg sync.WaitGroup
for off := int64(0); off < ix.UncompressedSize; off += 4 << 20 {
    wg.Add(1)
    go func(off int64) {
        defer wg.Done()
        buf := make([]byte, 64<<10)
        if _, err := r.ReadAt(buf, off); err != nil && err != io.EOF {
            log.Print(err)
        }
        // use buf...
    }(off)
}
wg.Wait()
```

Index files are GZIDX v1:

```go
ix, _ := gzip.ReadIndexFile("big.log.gz.gzidx")
b, _ := ix.Bytes()               // serialize
_ = ix.Validate(compSize, uncSize)
```

An index too large to hold opens in place: header and points at once, each
window when asked. `Slice` gives a `Reader` just the points around a read:

```go
lz, _ := gzip.OpenIndex(idxFile, idxSize)
sub, _ := lz.Slice(i, i+1)       // points i and i+1, with windows
z, _ := gzip.NewReaderAt(f, size, gzip.WithIndex(sub))
```

Index bytes are deterministic: the same stream gives the same index whatever
the worker count, chunking or decode path.

## Semantics and caveats

- **CRC verification on random access:** `ReadAt`/`Seek` decode only the
  chunks needed; gzip's member CRC32/ISIZE can only be checked when a whole
  member is consumed sequentially. Pass `WithVerifyCRC(true)` (default) for
  sequential `Read`/`WriteTo`; random `ReadAt` returns `ErrChecksum` only if
  a decoded region reaches a member trailer it can verify.
- **Multistream:** sequential decoding handles concatenated members by
  default (`Multistream(true)` / `Reader.Multistream`). Random access indexes
  the uncompressed stream across members; checkpoints at member boundaries
  carry no window.
- **Non-seekable input:** `NewReader`/`NewReaderWithOptions` decode generic
  streams in parallel through a bounded read-ahead buffer (sized from
  `Workers`, `ReadAhead` and `ChunkSize`); sources implementing `io.ReaderAt`
  skip the buffer. `Seek`/`ReadAt` need `NewReaderAt` and otherwise return
  `ErrNotSeekable`.
- **`BuildIndexReader`:** builds an index from a non-seekable stream in a
  single pass; the reader is consumed to EOF.
- **Errors:** `ErrHeader`, `ErrChecksum` (stdlib-compatible), plus
  `ErrCorrupt`, `ErrIndexCorrupt`, `ErrUnsupportedIndexVersion`,
  `ErrIndexMismatch`, `ErrNoIndex`, `ErrNotSeekable`, `ErrTooLarge`,
  `ErrInvalidOptions`. Use `errors.Is`.
- **Decompression bombs:** parallel chunk decoding is bounded by
  `MaxChunkRatio*ChunkSize` using the resolved target (a 4 MiB cap when auto)
  with a 64 MiB floor per chunk; `Read` streams output so sequential decoding
  is not pre-limited.
- **Buffer pools:** parallel decoding keeps output and back-reference buffers
  in process-wide pools so later Readers reuse them. The pools never hold
  more than was in use at once at the busiest point so far.
  `SetBufferPoolLimit` caps them in bytes at any time (0 disables pooling);
  `ReleaseBuffers` empties them and restarts the peak.

## CLI

```sh
go run ./cmd/rgz index -spacing 65536 -o file.gz.gzidx file.gz
go run ./cmd/rgz read -i file.gz.gzidx -offset 1048576 -size 4096 file.gz
go run ./cmd/rgz info file.gz
go run ./cmd/rgz bench -p 4 file.gz
go run ./cmd/rgz decode -p 4 -o out.bin file.gz
```

## Benchmarks

`cd benchmarks && go run . all` regenerates [BENCHMARKS.md](BENCHMARKS.md);
name one section to run just that:

- `go`: the root package's Go benchmarks, with `compress/gzip` and
  `compress/flate` baselines (`-benchtime`, `-count`).
- `chunksize`: the `ChunkSize` sweep and auto-tune on a generated 1 GiB fixture.
- `decoders`: go-rapidgzip against `compress/gzip`, klauspost/compress and
  pgzip in-process; libdeflate, the system `gzip`, `igzip`, `pigz` and
  `rapidgzip` CLIs when on PATH; and zlib-ng, ISA-L and rapidgzip's library
  through a small Python shim under `uvx` when available (`-workers`, `-size`,
  `-corpora`, `-fixture label=path`).

`-h` after a section lists its flags. The command lives in its own module
(`benchmarks`) so the root module stays dependency-free.

See [BENCHMARKS.md](BENCHMARKS.md) for the current Apple M4 Max numbers:
the Go suite uses an 8 MiB mixed payload, and the rapidgzip / Klaus Post
comparisons use a 1024 MiB realistic payload with deflate block flushes every
64 KiB.

On that 1024 MiB fixture the in-process library reaches ~750 MB/s at 1 worker,
~2660 MB/s at 4 workers and ~4900 MB/s at 8 workers (CLI: ~690 MB/s at 1
worker, scaling to ~2500 MB/s at 4 and ~4590 MB/s at 8), ahead of
`rapidgzip` 0.16.2 at every worker count.

\* Go's default compressor emits very large single deflate blocks for the
8 MiB synthetic payload, limiting splittable parallelism; inputs with more
frequent block boundaries (64 KiB flushes, typical log/BGZF-style streams)
scale much further.

## License and attribution

The sequential decode path and gzip framing follow the Go standard library's
`compress/gzip` and `compress/flate` design (BSD-3-Clause). The GZIDX v1
index format and parallel seek algorithm are modeled after `indexed_gzip`
(zlib license) and `rapidgzip` (MIT); this repository contains an independent
implementation guided by their specifications.
