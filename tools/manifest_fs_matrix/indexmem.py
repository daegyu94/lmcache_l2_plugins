# SPDX-License-Identifier: Apache-2.0
"""Memory and speed of a reader's peer index (``peers._Table``).

Builds a table from N synthetic PUT records (as ``parse_block`` returns them,
applied one log block at a time), then reports bytes per entry (tracemalloc
and RSS), apply, lookup and get time, and the time to drop every segment.
``--block`` larger than ``--n`` applies the whole log at once, as a reader's
rebuild did before it applied each block as it was parsed.

usage: PYTHONPATH=. python tools/manifest_fs_matrix/indexmem.py
           [--n 1000000] [--obj-mb 1] [--seg-mb 256] [--block 32]
"""

# Standard
import argparse
import os
import random
import time
import tracemalloc

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs.format import Entry
from lmcache_l2_plugins.manifest_fs.peers import _Table


def blocks(n: int, obj: int, seg: int, per_block: int, seed: int = 1):
    """Lists of PUT records, ``per_block`` at a time."""
    rnd = random.Random(seed)
    per_seg = max(1, seg // obj)
    out = []
    for i in range(n):
        s, k = divmod(i, per_seg)
        e = Entry(
            (1, 0x1234, s + 1),
            k * obj,
            obj,
            0xABCDEF0123456789,
            rnd.getrandbits(32),
            rnd.randbytes(16),
        )
        out.append((fmt.REC_PUT, rnd.randbytes(16), e, ""))
        if len(out) == per_block:
            yield out
            out = []
    if out:
        yield out


def rss() -> int:
    with open("/proc/self/statm") as f:
        return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")


def build(a, trace: bool) -> tuple[_Table, float, int]:
    if trace:
        tracemalloc.start()
    t, spent = _Table(), 0.0
    for blk in blocks(a.n, a.obj_mb << 20, a.seg_mb << 20, a.block):
        t0 = time.perf_counter()
        t.apply(blk)
        spent += time.perf_counter() - t0
    del blk  # what a log read leaves behind, not the read itself
    used = tracemalloc.get_traced_memory()[0] if trace else 0
    if trace:
        tracemalloc.stop()
    return t, spent, used


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=1_000_000)
    ap.add_argument("--obj-mb", type=int, default=1)
    ap.add_argument("--seg-mb", type=int, default=256)
    ap.add_argument("--block", type=int, default=32, help="records per log block")
    a = ap.parse_args()

    r0 = rss()
    t, apply_s, _ = build(a, trace=False)
    grown = rss() - r0  # what pymalloc keeps of the freed records counts
    traced = build(a, trace=True)[2]
    keys = [
        r[1] for blk in blocks(a.n, a.obj_mb << 20, a.seg_mb << 20, 4096) for r in blk
    ]
    rnd = random.Random(2)
    hits = rnd.sample(keys, 200_000)
    misses = [rnd.randbytes(16) for _ in range(200_000)]
    del keys
    contains = getattr(t, "index", t).__contains__

    def per_op(fn, xs) -> float:
        t0 = time.perf_counter()
        for x in xs:
            fn(x)
        return (time.perf_counter() - t0) / len(xs) * 1e9

    hit_ns, miss_ns, get_ns = (
        per_op(contains, hits),
        per_op(contains, misses),
        per_op(t.get, hits),
    )
    segs = list(t.by_seg)
    t0 = time.perf_counter()
    for s in segs:
        t.apply([(fmt.REC_DROP, s)])
    drop_s = time.perf_counter() - t0
    assert not any(map(contains, hits[:1000]))
    print(
        "n=%d seg=%dMiB segments=%d  traced %.1f B/entry  rss %.1f B/entry  "
        "apply %.0f ns/put  lookup hit %.0f ns miss %.0f ns  get %.0f ns  "
        "drop %.2f ms/segment (%.0f ns/entry)"
        % (
            a.n,
            a.seg_mb,
            len(segs),
            traced / a.n,
            grown / a.n,
            apply_s / a.n * 1e9,
            hit_ns,
            miss_ns,
            get_ns,
            drop_s / len(segs) * 1e3,
            drop_s / a.n * 1e9,
        )
    )


if __name__ == "__main__":
    main()
