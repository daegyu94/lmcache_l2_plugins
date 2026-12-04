# SPDX-License-Identifier: Apache-2.0
"""Store latency while an OwnerPool rotates its manifest log, on a local disk.

Fills a pool with ``--live`` tiny objects (one 4 KiB block each), then runs
``--threads`` writers storing batches of ``--batch`` new objects while the log
is made to rotate ``--rotations`` times: after each rotation the log's capacity
is cut to ``--headroom`` x the compacted log past its end, so the next
rotation comes after that much appending instead of 7x the live set. Prints
store latency (all, and of stores that overlapped a rotation) and how long
each rotation phase took.

usage: rotbench.py <dir> [--live 300000] [--threads 4] [--batch 32]
"""

# Standard
import argparse
import functools
import mmap
import os
import shutil
import threading
import time

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs.pool import OwnerPool

OBJ = 64


def items(base: int, n: int, buf: memoryview) -> list:
    out = []
    for i in range(base, base + n):
        skey = "m@0@0@%064x" % i
        out.append((fmt.key_hash(skey), skey, buf, 7))
    return out


def q(xs: list, p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p * len(xs)))] if xs else 0.0


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--live", type=int, default=300_000)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--batch", type=int, default=32)
    ap.add_argument("--rotations", type=int, default=3)
    ap.add_argument("--headroom", type=float, default=0.5)
    a = ap.parse_args()
    shutil.rmtree(a.dir, ignore_errors=True)
    mm = mmap.mmap(-1, mmap.PAGESIZE)
    mm[:OBJ] = os.urandom(OBJ)
    buf = memoryview(mm)[:OBJ]
    cap = int((a.live * 2 + 200_000) * fmt.BLOCK * 1.2)
    pool = OwnerPool(a.dir, "a", capacity_bytes=cap, streams=4, write_threads=4)
    t0 = time.monotonic()
    for b in range(0, a.live, 512):
        assert pool.store(items(b, min(512, a.live - b), buf))[1]
    print("filled %d objects in %.1f s" % (a.live, time.monotonic() - t0))

    phases: dict = {}
    marks: dict = {}  # phase: [(start, end)]
    done = threading.Event()
    lock = threading.Lock()

    def headroom() -> None:
        pool._log_cap = pool._log_next + max(16, int(pool._log_next * a.headroom))

    def timed(name: str, fn, after=None):
        @functools.wraps(fn)
        def wrapper(*args, **kw):
            s = time.monotonic()
            try:
                return fn(*args, **kw)
            finally:
                e = time.monotonic()
                with lock:
                    phases.setdefault(name, []).append(e - s)
                    marks.setdefault(name, []).append((s, e))
                if after:
                    after()

        return wrapper

    def rotated() -> None:
        headroom()
        with lock:
            n = len(phases.get("switch", phases.get("rotate", [])))
        if n >= a.rotations:
            done.set()

    if hasattr(pool, "_switch"):  # background rotation
        pool._write_log = timed("write_log", pool._write_log)
        pool._switch = timed("switch", pool._switch, rotated)
        if hasattr(pool, "_snapshot"):  # the index copy under the locks
            pool._snapshot = timed("snapshot", pool._snapshot)
    else:
        pool._rotate = timed("rotate", pool._rotate, rotated)
    with pool._log_lock:
        headroom()

    lat: list = []  # (start, end)
    nxt = [a.live]

    def writer() -> None:
        while not done.is_set():
            with lock:
                base = nxt[0]
                nxt[0] += a.batch
            s = time.monotonic()
            ok = pool.store(items(base, a.batch, buf))[1]
            e = time.monotonic()
            assert ok
            with lock:
                lat.append((s, e))

    ts = [threading.Thread(target=writer) for _ in range(a.threads)]
    t0 = time.monotonic()
    for t in ts:
        t.start()
    done.wait(600)
    done.set()
    for t in ts:
        t.join()
    wall = time.monotonic() - t0
    all_ms = [1e3 * (e - s) for s, e in lat]
    print(
        "live %d, %d stores of %d in %.1f s: p50 %.1f p99 %.1f max %.1f ms"
        % (
            a.live,
            len(all_ms),
            a.batch,
            wall,
            q(all_ms, 0.5),
            q(all_ms, 0.99),
            max(all_ms),
        )
    )
    for name, xs in phases.items():
        near = [
            1e3 * (e - s)
            for s, e in lat
            if any(s < me and e > ms for ms, me in marks[name])
        ]
        print(
            "  %s: n=%d mean %.1f max %.1f ms; stores overlapping it: %d,"
            " p50 %.1f p99 %.1f max %.1f ms"
            % (
                name,
                len(xs),
                1e3 * sum(xs) / len(xs),
                1e3 * max(xs),
                len(near),
                q(near, 0.5),
                q(near, 0.99),
                max(near, default=0.0),
            )
        )
    pool.close()
    shutil.rmtree(a.dir, ignore_errors=True)


if __name__ == "__main__":
    main()
