"""Latency breakdown of manifest_fs stores and loads (one OwnerPool, local).

Times, per call, the phases a store and a load go through, by wrapping the
engine's functions (the engine itself is unchanged):
  store: payload checks (CRC32 + XXH3-128), object write (O_DIRECT pwritev),
         manifest commit = append (record encode + pwrite) + fdatasync, rest
         (placement, index, release) = store total - the above
  load:  lookup (in-memory index), read (preadv), checks
Concurrency: `--writers` threads store batches at once (group commit shares
one append + sync among the batches waiting).

usage: breakdown.py ROOT [--sizes 4,8,16,32] [--batch-mib 128] [--batches 40]
                         [--writers 1,4]
"""

import argparse
import collections
import json
import mmap
import os
import random
import shutil
import threading
import time

from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs import pool as pool_mod

T = collections.defaultdict(list)  # phase -> seconds per call
_tl = threading.local()


def timed(name, fn):
    def w(*a, **k):
        t = time.perf_counter()
        try:
            return fn(*a, **k)
        finally:
            T[name].append(time.perf_counter() - t)
    return w


def install():
    fmt.payload_checks = timed("store.checks", fmt.payload_checks)
    fmt.payload_checks_parts = timed("load.checks", fmt.payload_checks_parts)
    pool_mod.write_object = timed("store.write", pool_mod.write_object)
    pool_mod._read_object = timed("load.read+checks", pool_mod._read_object)
    pool_mod.OwnerPool._append = timed("commit.append+sync", pool_mod.OwnerPool._append)
    pool_mod.OwnerPool._commit = timed("commit.total", pool_mod.OwnerPool._commit)
    real_sync = os.fdatasync
    pool_mod.os.fdatasync = timed("commit.fdatasync", real_sync)


def payload(n, seed):
    mm = mmap.mmap(-1, fmt.round_up(n, mmap.PAGESIZE))
    mm[:n] = random.Random(seed).randbytes(min(n, 1 << 20)) * (n // min(n, 1 << 20))
    return mm, memoryview(mm)[:n]


def pct(xs, q):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))] * 1000, 3) if xs else None


def run(root, size_mib, batch_mib, batches, writers):
    shutil.rmtree(root, ignore_errors=True)
    os.makedirs(root)
    size = size_mib << 20
    per = max(1, batch_mib // size_mib)
    cap = (batches * writers * per * size) * 2 + (4 << 30)
    p = pool_mod.OwnerPool(root, "p", cap, streams=16)
    bufs = [payload(size, s) for s in range(per)]
    T.clear()
    nxt = [0]
    lock = threading.Lock()
    store_t = []

    def worker():
        for _ in range(batches):
            with lock:
                b = nxt[0]
                nxt[0] += 1
            items = []
            for j in range(per):
                skey = "m@0@0@%064x" % (b * per + j)
                items.append((fmt.key_hash(skey), skey, bufs[j][1], 7))
            t = time.perf_counter()
            _, ok = p.store(items)
            store_t.append(time.perf_counter() - t)
            assert ok

    ts = [threading.Thread(target=worker) for _ in range(writers)]
    t0 = time.perf_counter()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    wall = time.perf_counter() - t0
    store_phases = {k: list(v) for k, v in T.items()}
    # Loads: every key, one at a time (lookup + read + checks).
    T.clear()
    dst_mm = mmap.mmap(-1, fmt.round_up(size, mmap.PAGESIZE))
    dst = memoryview(dst_mm)[:size]
    look, load = [], []
    for k in range(nxt[0] * per):
        skey = "m@0@0@%064x" % k
        kh = fmt.key_hash(skey)
        t = time.perf_counter()
        e = p.lookup(kh)
        t1 = time.perf_counter()
        assert e is not None and p.read(kh, e, dst, 7) is None
        load.append(time.perf_counter() - t1)
        look.append(t1 - t)
    load_phases = {k: list(v) for k, v in T.items()}
    p.close()
    shutil.rmtree(root, ignore_errors=True)

    def per_store(name):  # seconds per store call
        return sum(store_phases.get(name, [])) / max(1, len(store_t))

    tot = sum(store_t) / len(store_t)
    checks, write = per_store("store.checks"), per_store("store.write")
    commit, sync = per_store("commit.total"), per_store("commit.fdatasync")
    append = per_store("commit.append+sync") - sync
    # Writes of one batch run in parallel on writer threads: their summed time
    # exceeds the wall time they take; report both.
    out = {
        "size_mib": size_mib, "objects_per_batch": per, "writers": writers,
        "store_gibps": round(nxt[0] * per * size / wall / (1 << 30), 2),
        "store_batch_ms": {"p50": pct(store_t, 0.5), "p99": pct(store_t, 0.99), "mean": round(tot * 1000, 3)},
        "per_batch_mean_ms": {
            "checks_sum": round(checks * 1000, 3), "write_sum": round(write * 1000, 3),
            "manifest_commit": round(commit * 1000, 3), "of_which_fdatasync": round(sync * 1000, 3),
            "of_which_append_encode_pwrite": round(append * 1000, 3),
        },
        "commits_per_batch": round(len(store_phases.get("commit.append+sync", [])) / max(1, len(store_t)), 3),
        "manifest_share_of_store": round(commit / tot, 4) if tot else None,
        "load_object_ms": {"lookup_p50": pct(look, 0.5), "read_checks_p50": pct(load, 0.5),
                           "checks_p50": pct(load_phases.get("load.checks", []), 0.5)},
    }
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--sizes", default="4,8,16,32")
    ap.add_argument("--batch-mib", type=int, default=128)
    ap.add_argument("--batches", type=int, default=40)
    ap.add_argument("--writers", default="1,4")
    a = ap.parse_args()
    install()
    for w in [int(x) for x in a.writers.split(",")]:
        for s in [int(x) for x in a.sizes.split(",")]:
            print("BD", json.dumps(run(a.root, s, a.batch_mib, a.batches, w)), flush=True)


if __name__ == "__main__":
    main()
