# TODO

## Single-thread gap to libdeflate

In-process on the 64 MiB fixtures (M4 Max), libdeflate decodes 1.9x (realistic)
to 2.9x (text) faster. Of the gap on realistic, ~15% is CRC32 and ~75% the
decode loop; the rest is safe-mode bounds checks.

- **CRC32**: Go's `hash/crc32` runs 11.8 GB/s on arm64 (one serial `CRC32X`
  chain); libdeflate's PMULL folding runs 82 GB/s. Closing it needs assembly
  (3-way interleaved `CRC32X` plus combine, or PMULL), a first for this module.
- **Paired literals**: an entry decoding two short literals (libdeflate's
  fused entries) gave text +12% in `fastDict`/`fastBytes`, but building the
  extra 2048-entry table per block cost realistic 5% (many small blocks). Needs
  a cheaper build: fill pairs per literal code, not per table index, or skip
  blocks whose literal codes are too long to pair.
- **Untried from libdeflate's fastloop**: preload the next litlen entry before
  the match copy; consume code and extra bits in one shift, reading the extras
  from a saved copy of the bit buffer; NEON or unconditional multi-word match
  copy.
