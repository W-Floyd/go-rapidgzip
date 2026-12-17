#!/bin/sh
# Fair comparison of go-rapidgzip and rapidgzip (installed via uvx) on one
# shared, generated fixture:
#
#   1. CLI vs CLI: `rgz decode -p N` vs `rapidgzip -d -P N`, wall time,
#      interleaved samples, warm page cache.
#   2. In-process library decode: Go benchmark (BenchmarkFixtureFileDecode)
#      vs Python `rapidgzip.RapidgzipFile`, matched worker counts.
#
# Both sides decode the same file to /dev/null / io.Discard and verify CRC32
# (default behavior on both sides).
#
# Usage:
#   ./scripts/bench-rapidgzip.sh
#   BENCH_SIZE_MB=256 BENCH_BLOCK_KIB=64 BENCH_CORPUS=text ./scripts/bench-rapidgzip.sh
#   RUNS=5 LIB_BENCHTIME=1s ./scripts/bench-rapidgzip.sh
#   RAPIDGZIP_VERSION=0.16.2 ./scripts/bench-rapidgzip.sh
set -eu

cd "$(dirname "$0")/.."

RUNS="${RUNS:-5}"
LIB_BENCHTIME="${LIB_BENCHTIME:-500ms}"
BENCH_SIZE_MB="${BENCH_SIZE_MB:-64}"
BENCH_BLOCK_KIB="${BENCH_BLOCK_KIB:-64}"
BENCH_CORPUS="${BENCH_CORPUS:-mixed}"
RAPIDGZIP_VERSION="${RAPIDGZIP_VERSION:-}"

if ! command -v uvx >/dev/null 2>&1; then
    echo "uvx not found; skipping rapidgzip benchmark" >&2
    exit 0
fi

tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/go-rapidgzip-bench.XXXXXX")"
trap 'rm -rf "$tmpdir"' EXIT

if [ -n "$RAPIDGZIP_VERSION" ]; then
    rg_spec="rapidgzip==$RAPIDGZIP_VERSION"
else
    rg_spec="rapidgzip"
fi

# Resolve the actual binary once so uvx's startup overhead is not measured.
rg_bin="$(uvx --from "$rg_spec" which rapidgzip 2>/dev/null | tail -1 || true)"
if [ -z "$rg_bin" ] || [ ! -x "$rg_bin" ]; then
    rg_bin="$(command -v rapidgzip || true)"
fi
if [ -z "$rg_bin" ]; then
    echo "could not resolve rapidgzip binary from uvx; skipping" >&2
    exit 0
fi

rg_version="$("$rg_bin" --version 2>/dev/null | sed -n 's/.* version \([^ ]*\).*/\1/p' | head -1)"
if [ -z "$rg_version" ]; then
    rg_version="unknown"
fi

go build -o "$tmpdir/rgz" ./cmd/rgz

fixture="$tmpdir/bench.gz"
BENCH_FIXTURE_OUT="$fixture" BENCH_SIZE_MB="$BENCH_SIZE_MB" \
    BENCH_BLOCK_KIB="$BENCH_BLOCK_KIB" BENCH_CORPUS="$BENCH_CORPUS" \
    go test -run '^TestWriteBenchFixture$' . >/dev/null

payload_bytes=$((BENCH_SIZE_MB * 1048576))
compressed_bytes="$(wc -c <"$fixture" | tr -d ' ')"

# Ensure rapidgzip's package environment is warm before timing.
"$rg_bin" -d -f -P 1 -o /dev/null "$fixture" >/dev/null 2>&1

workers="1 2 4 8"
max_cpu="$(sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 8)"
workers=""
for w in 1 2 4 8; do
    if [ "$w" -le "$max_cpu" ]; then
        workers="$workers $w"
    fi
done

cli_out="$tmpdir/cli.tsv"
python3 - "$tmpdir/rgz" "$rg_bin" "$fixture" "$RUNS" "$payload_bytes" "$workers" "$cli_out" <<'PY'
import os, statistics, subprocess, sys, time

rgz, rg, fixture, runs, payload, workers, out_path = (
    sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]),
    int(sys.argv[5]), [int(x) for x in sys.argv[6].split()], sys.argv[7],
)
devnull = subprocess.DEVNULL

def run(cmd):
    t0 = time.perf_counter_ns()
    subprocess.run(cmd, check=True, stdout=devnull, stderr=devnull)
    return time.perf_counter_ns() - t0

rows = []
for w in workers:
    go_cmd = [rgz, "decode", "-p", str(w), "-chunk", "1048576", "-o", "/dev/null", fixture]
    rg_cmd = [rg, "-d", "-f", "-P", str(w), "-o", "/dev/null", fixture]
    # Warmup both.
    run(go_cmd)
    run(rg_cmd)
    go_times, rg_times = [], []
    for i in range(runs):
        # Interleave A/B and alternate order to cancel drift.
        if i % 2 == 0:
            go_times.append(run(go_cmd))
            rg_times.append(run(rg_cmd))
        else:
            rg_times.append(run(rg_cmd))
            go_times.append(run(go_cmd))
    for tool, times in (("rgz decode", go_times), ("rapidgzip -d", rg_times)):
        best = min(times)
        med = int(statistics.median(times))
        rows.append((tool, w, best, med))
with open(out_path, "w") as f:
    for tool, w, best, med in rows:
        f.write(f"{tool}\t{w}\t{best}\t{med}\n")
PY

lib_go_out="$tmpdir/lib-go.txt"
BENCH_FIXTURE_IN="$fixture" go test -run '^$' -bench '^BenchmarkFixtureFileDecode$' \
    -benchmem -benchtime="$LIB_BENCHTIME" . >"$lib_go_out" 2>&1

lib_py_out="$tmpdir/lib-py.tsv"
uvx --from "$rg_spec" python - "$fixture" "$RUNS" "$payload_bytes" "$workers" "$lib_py_out" <<'PY'
import statistics, sys, time
import rapidgzip

fixture, runs, payload, workers, out_path = (
    sys.argv[1], int(sys.argv[2]), int(sys.argv[3]),
    [int(x) for x in sys.argv[4].split()], sys.argv[5],
)
buf = bytearray(4 << 20)
rows = []
for w in workers:
    def one():
        f = rapidgzip.RapidgzipFile(fixture, parallelization=w, chunk_size=1 << 20)
        try:
            total = 0
            while True:
                n = f.readinto(buf)
                if not n:
                    break
                total += n
            if total != payload:
                raise RuntimeError(f"short read {total} != {payload}")
        finally:
            f.close()

    one()  # warmup
    times = []
    for _ in range(runs):
        t0 = time.perf_counter_ns()
        one()
        times.append(time.perf_counter_ns() - t0)
    rows.append((w, min(times), int(statistics.median(times))))
with open(out_path, "w") as f:
    for w, best, med in rows:
        f.write(f"{w}\t{best}\t{med}\n")
PY

tmpmd="$tmpdir/rapidgzip.md"
cat >"$tmpmd" <<EOF
<!-- RAPIDGZIP:START (generated by scripts/bench-rapidgzip.sh; do not edit by hand) -->
- rapidgzip: \`$rg_version\` (via \`uvx rapidgzip\`)
- Fixture: ${BENCH_SIZE_MB} MiB uncompressed (\`$BENCH_CORPUS\`, deflate block flush every ${BENCH_BLOCK_KIB} KiB, \`compress/gzip\` default level), ${compressed_bytes} bytes compressed
- Runs: $RUNS interleaved samples per case, warm page cache, best / median
- Verification: CRC32 on for both sides; decode discarded to \`/dev/null\` (CLI) or reused buffer (library)
- Go: \`$(go version)\`; platform: \`$(go env GOOS)/$(go env GOARCH)\`

**CLI vs CLI** (\`rgz decode -p N -chunk 1048576 -o /dev/null\` vs \`rapidgzip -d -P N -o /dev/null\`):

| tool | workers | best ms | median ms | best MB/s | median MB/s |
| --- | ---: | ---: | ---: | ---: | ---: |
EOF

awk -F'\t' -v payload="$payload_bytes" '{printf "| %s | %d | %.2f | %.2f | %.1f | %.1f |\n", $1, $2, $3/1e6, $4/1e6, payload/($3/1e9)/1048576, payload/($4/1e9)/1048576}' "$cli_out" >>"$tmpmd"

cat >>"$tmpmd" <<'EOF'

**In-process library decode** (Go `BenchmarkFixtureFileDecode` vs Python `rapidgzip.RapidgzipFile`):

| library | workers | ns/op (best) | MB/s |
| --- | ---: | ---: | ---: |
EOF

awk '
/^BenchmarkFixtureFileDecode\/workers=/ {
    name = $1
    sub(/^.*workers=/, "", name)
    sub(/-[0-9]+$/, "", name)
    ns = ""; mb = ""
    for (i = 2; i <= NF; i++) {
        if ($(i+1) == "ns/op") { ns = $i }
        else if ($(i+1) == "MB/s") { mb = $i }
    }
    if (ns != "") printf "| go-rapidgzip | %s | %s | %s |\n", name, ns, mb
}
' "$lib_go_out" >>"$tmpmd"

awk -F'\t' -v payload="$payload_bytes" '{printf "| rapidgzip (Python) | %d | %d | %.1f |\n", $1, $2, payload/($2/1e9)/1048576}' "$lib_py_out" >>"$tmpmd"

echo '<!-- RAPIDGZIP:END -->' >>"$tmpmd"

python3 - "$tmpmd" <<'PY'
import pathlib, sys

generated = pathlib.Path(sys.argv[1]).read_text()
path = pathlib.Path("BENCHMARKS.md")
if path.exists():
    text = path.read_text()
else:
    text = (
        "# Benchmarks\n\n"
        "Run `./scripts/update-benchmarks.sh` to regenerate the Go suite.\n\n"
        "<!-- BENCHMARKS:START -->\n<!-- BENCHMARKS:END -->\n"
    )
start = "<!-- RAPIDGZIP:START"
end = "<!-- RAPIDGZIP:END -->"
i = text.find(start)
j = text.find(end)
body = generated.rstrip("\n")
if i >= 0 and j >= i:
    prefix = text[:i].rstrip("\n")
    suffix = text[j + len(end):].lstrip("\n")
    text = (prefix + "\n\n" if prefix else "") + body + "\n"
    if suffix:
        text += "\n" + suffix
else:
    text = text.rstrip("\n") + "\n\n" + body + "\n"
path.write_text(text)
PY

echo "updated RAPIDGZIP section in BENCHMARKS.md"
