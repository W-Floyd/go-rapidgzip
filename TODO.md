# TODO

Remaining work for go-rapidgzip. See `PLAN.md` for the design.

- [x] Fixture byte-compatibility test for GZIDX v1 (generated in-memory; no binary fixtures checked in).
- [x] BGZF fast path: detect `BC` extra subfield / `BSIZE`, decode BGZF blocks independently without the finder, build index by scanning headers.
- [x] Sparse window storage (store only used window bytes / compressed per rapidgzip's `Window` sparsity) and denser window compression.
- [x] Support `NewReaderAt` with unknown compressed size (`size <= 0` / no exact size upfront).
- [x] `RenderBuffer`-style zero-copy output (avoid copying resolved chunk buffers out).
- [x] Parallel decoding for non-seekable inputs (read-ahead buffer abstraction like rapidgzip's `SharedFileReader`/`SinglePassFileReader`).
- [x] Longer fuzz runs / expanded in-code seeds for `FuzzReaderDecode` and `FuzzIndexBytes` (no corpus files checked in; nightly: `go test -fuzz=FuzzReaderDecode -fuzztime=10m ./...`).
- [x] CLI integration test for `cmd/rgz` (`index`→`info`→`read`/`decode` roundtrip, `-p 1` vs `-p N` identical output).
