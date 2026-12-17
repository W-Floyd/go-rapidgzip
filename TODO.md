# TODO

## Single-thread gap to libdeflate

In-process on the 64 MiB fixtures (M4 Max), libdeflate decoded 1.9x (realistic)
to 2.9x (text) faster before the fastloop work in fcd271b..aa2284f. Of the gap
on realistic, ~15% was CRC32 and ~75% the decode loop.

- **CRC32**: Go's `hash/crc32` runs 11.8 GB/s on arm64 (one serial `CRC32X`
  chain); libdeflate's PMULL folding runs 82 GB/s. golang/go has open arm64
  work for CRC32C and CRC64 only. `github.com/snissn/go-crc32-asm` (MIT) has
  IEEE PMULL folding for arm64 and amd64; unmeasured here.
- **Paired literals**: a second litlen table whose entries can decode two
  short literals (libdeflate's fused entries). With the table filled per pair
  of short codes, text gains 13-19% but realistic loses ~4.6% (build ~3.5%,
  two-byte chain ~2.7%) and mixed ~3%: realistic's literal codes rarely pair.
  Needs a per-block choice between the single and paired loop, i.e. a second
  copy of each fast loop.
- **NEON match copy**: libdeflate copies matches with SIMD on arm64; Go has no
  vector intrinsics outside GOEXPERIMENT=simd.
