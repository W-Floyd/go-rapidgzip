#!/bin/sh
# Measure ChunkSize sweep and auto-tune throughput on one generated fixture
# and update the CHUNKSIZE section in BENCHMARKS.md.
#
# Usage:
#   ./scripts/bench-chunksize.sh
#   BENCH_SIZE_MB=256 BENCH_FIXTURE_IN=/tmp/real1g.gz ./scripts/bench-chunksize.sh
#   BENCH_REPS=5 ./scripts/bench-chunksize.sh
set -eu

cd "$(dirname "$0")/.."

BENCH_SIZE_MB="${BENCH_SIZE_MB:-1024}"
BENCH_BLOCK_KIB="${BENCH_BLOCK_KIB:-64}"
BENCH_CORPUS="${BENCH_CORPUS:-realistic}"
BENCH_REPS="${BENCH_REPS:-3}"

tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/go-rapidgzip-chunksize.XXXXXX")"
trap 'rm -rf "$tmpdir"' EXIT

fixture="${BENCH_FIXTURE_IN:-$tmpdir/bench.gz}"
if [ -z "${BENCH_FIXTURE_IN:-}" ]; then
    BENCH_FIXTURE_OUT="$fixture" BENCH_SIZE_MB="$BENCH_SIZE_MB" \
        BENCH_BLOCK_KIB="$BENCH_BLOCK_KIB" BENCH_CORPUS="$BENCH_CORPUS" \
        go test -run '^TestWriteBenchFixture$' . >/dev/null
fi

section="$tmpdir/chunksize.md"
BENCH_FIXTURE_IN="$fixture" BENCH_CHUNKSWEEP_OUT="$section" \
    BENCH_SIZE_MB="$BENCH_SIZE_MB" BENCH_BLOCK_KIB="$BENCH_BLOCK_KIB" \
    BENCH_CORPUS="$BENCH_CORPUS" BENCH_REPS="$BENCH_REPS" \
    go test -run '^TestBenchChunkSweep$' -v . >"$tmpdir/test.log" 2>&1 || {
        cat "$tmpdir/test.log" >&2
        exit 1
    }

python3 - "$section" <<'PY'
import pathlib, sys

generated = pathlib.Path(sys.argv[1]).read_text()
path = pathlib.Path("BENCHMARKS.md")
if path.exists():
    text = path.read_text()
else:
    text = "# Benchmarks\n\n"
start = "<!-- CHUNKSIZE:START"
end = "<!-- CHUNKSIZE:END -->"
i = text.find(start)
j = text.find(end)
body = generated.rstrip("\n") + "\n"
if i >= 0 and j >= i:
    prefix = text[:i].rstrip("\n")
    suffix = text[j + len(end):].lstrip("\n")
    out = (prefix + "\n\n" if prefix else "") + body
    if suffix:
        out += "\n" + suffix
else:
    out = text.rstrip("\n") + "\n\n" + body
path.write_text(out)
PY

echo "updated CHUNKSIZE section in BENCHMARKS.md"
