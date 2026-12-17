"""Time one in-process decode for `go run . decoders`, which runs this under uvx.

usage: pydecode.py LIB WORKERS FILE   print the decode's seconds
       pydecode.py LIB probe          exit 0 if LIB imports

LIB is zlib (the gzip module), zlib-ng, isal or rapidgzip. The timer covers
only the streaming decode, so interpreter and uvx startup are excluded.
"""

import sys
import time


def opener(lib, workers):
    if lib == "zlib":
        import gzip
        return lambda p: gzip.open(p, "rb")
    if lib == "zlib-ng":
        from zlib_ng import gzip_ng
        return lambda p: gzip_ng.open(p, "rb")
    if lib == "isal":
        from isal import igzip
        return lambda p: igzip.open(p, "rb")
    if lib == "rapidgzip":
        import rapidgzip
        return lambda p: rapidgzip.RapidgzipFile(p, parallelization=workers)
    raise SystemExit(f"unknown library {lib!r}")


lib, mode = sys.argv[1], sys.argv[2]
if mode == "probe":
    opener(lib, 1)
    sys.exit(0)
open_ = opener(lib, int(mode))
start = time.perf_counter()
with open_(sys.argv[3]) as f:
    while f.read(1 << 22):
        pass
print(time.perf_counter() - start)
