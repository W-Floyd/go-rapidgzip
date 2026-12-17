# TODO

Remaining work for go-rapidgzip. See `PLAN.md` for the design.

- [ ] Check in a fixture produced by real `indexed_gzip`/`rapidgzip` (`.gz` + `.gzidx`) and add a byte-compatibility test against it.
- [ ] BGZF fast path: detect `BC` extra subfield / `BSIZE`, decode BGZF blocks independently without the finder, build index by scanning headers.
- [ ] Sparse window storage (store only used window bytes / compressed per rapidgzip's `Window` sparsity) and denser window compression.
- [ ] Support `NewReaderAt` with unknown compressed size (`size <= 0` / no exact size upfront).
- [ ] `RenderBuffer`-style zero-copy output (avoid copying resolved chunk buffers out).
- [ ] Parallel decoding for non-seekable inputs (read-ahead buffer abstraction like rapidgzip's `SharedFileReader`/`SinglePassFileReader`).
- [ ] Longer fuzz runs / checked-in seed corpus for `FuzzReaderDecode` and `FuzzIndexBytes`.
- [ ] CLI integration test for `cmd/rgz` (`index`→`info`→`read`/`decode` roundtrip, `-p 1` vs `-p N` identical output).
