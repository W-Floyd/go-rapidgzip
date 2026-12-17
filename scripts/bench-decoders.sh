#!/bin/sh
# Compare go-rapidgzip with the fastest gzip decoders available,
# single-threaded and with WORKERS workers: Go decoders in-process, and the
# system gzip, libdeflate-gunzip, igzip, pigz and rapidgzip CLIs when they are
# on PATH. The harness is benchmarks/decoders (its own module). Updates the
# DECODERS section of BENCHMARKS.md, or OUT.
#
# Usage:
#   ./scripts/bench-decoders.sh
#   WORKERS=8 RUNS=7 BENCH_SIZE_MB=256 ./scripts/bench-decoders.sh
set -eu

cd "$(dirname "$0")/.."

RUNS="${RUNS:-5}"
WORKERS="${WORKERS:-4}"
BENCH_SIZE_MB="${BENCH_SIZE_MB:-64}"
CORPORA="${CORPORA:-realistic text mixed random}"
OUT="${OUT:-$PWD/BENCHMARKS.md}"

tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/go-rapidgzip-decoders.XXXXXX")"
trap 'rm -rf "$tmpdir"' EXIT

go build -o "$tmpdir/rgz" ./cmd/rgz

args=""
for corpus in $CORPORA; do
    BENCH_FIXTURE_OUT="$tmpdir/$corpus.gz" BENCH_SIZE_MB="$BENCH_SIZE_MB" BENCH_CORPUS="$corpus" \
        go test -count=1 -run '^TestWriteBenchFixture$' . >/dev/null
    args="$args $corpus=$tmpdir/$corpus.gz"
done
# Most gzip files in the wild come from zlib, whose block layout differs from
# compress/gzip's.
if [ -f "$tmpdir/realistic.gz" ]; then
    gzip -dc "$tmpdir/realistic.gz" | gzip -6 -c >"$tmpdir/zlib-6.gz"
    args="zlib-6=$tmpdir/zlib-6.gz $args"
fi

(cd benchmarks/decoders && go build -o "$tmpdir/decoders" .)
# shellcheck disable=SC2086 # args is a list of label=path words
"$tmpdir/decoders" -runs "$RUNS" -workers "$WORKERS" -rgz "$tmpdir/rgz" -o "$OUT" $args
echo "updated DECODERS section in $OUT" >&2
