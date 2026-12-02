# SPDX-License-Identifier: Apache-2.0
"""Local micro-benchmarks of the Python and Rust manifest_fs adapters.

Drives both through LMCache's L2 adapter interface (submit_store_task /
submit_load_task with L1 memory objects) on a local directory. Modes:

- throughput: store every batch, then load every batch; GiB/s and process
  CPU s/GiB per phase.
- gaps: rounds of ``--inflight`` batches (half stores, half loads) separated
  by ``--gap-ms`` of idle time; GiB/s, CPU s/GiB and CPU by thread group.
- latency: ``--inflight`` batches always in flight, half stores and half
  loads; load and store task latency percentiles, GiB/s, CPU s/GiB.
- index: four pools of ``--entries`` small objects each, filled at once
  (three by child processes); the reader's resident memory growth per
  indexed entry (own pool plus three peers), as capsweep measures it.

    python tools/manifest_fs_matrix/nativebench.py --root /local/dir --mode gaps
"""

# Standard
import argparse
import collections
import ctypes
import mmap
import os
import random
import re
import resource
import select
import shutil
import statistics
import subprocess
import sys
import threading
import time

# Third Party
from lmcache.v1.distributed.api import MemoryLayoutDesc, ObjectKey
from lmcache.v1.distributed.internal_api import L1MemoryDesc
from lmcache.v1.memory_management import (
    MemoryFormat,
    MemoryObjMetadata,
    TensorMemoryObj,
)
from lmcache.v1.platform import consume_fd
import torch

# First Party
from lmcache_l2_plugins.manifest_fs import (
    ManifestFsL2Adapter,
    ManifestFsL2AdapterConfig,
    ManifestFsNativeL2Adapter,
)

GiB = 1 << 30
LAYOUT = {0: MemoryLayoutDesc(shapes=[], dtypes=[])}
IMPLS = {"python": ManifestFsL2Adapter, "rust": ManifestFsNativeL2Adapter}


def cpu_s() -> float:
    r = resource.getrusage(resource.RUSAGE_SELF)
    return r.ru_utime + r.ru_stime


def thread_cpu() -> dict:
    """CPU seconds per thread id: (name, seconds), from schedstat (exact;
    the tick-sampled stat fields miss short bursts on many threads)."""
    out = {}
    for tid in os.listdir("/proc/self/task"):
        try:
            with open(f"/proc/self/task/{tid}/comm") as f:
                name = f.read().strip()
            with open(f"/proc/self/task/{tid}/schedstat") as f:
                ns = int(f.read().split()[0])
        except OSError:
            continue
        out[tid] = (name, ns / 1e9)
    return out


def by_group(before: dict, after: dict) -> dict:
    """CPU seconds spent between two snapshots, by thread name sans number."""
    groups: dict = collections.Counter()
    for tid, (name, s) in after.items():
        spent = s - before.get(tid, (name, 0.0))[1]
        groups[re.sub(r"[-_]?\d+$", "", name)] += spent
    return {k: round(v, 2) for k, v in groups.most_common(8)}


def rss_mib() -> float:
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    raise RuntimeError("no VmRSS")


def make_objs(tensor: torch.Tensor, count: int, size: int, offset: int) -> list:
    shape = torch.Size([size // 2])
    objs = []
    for i in range(count):
        start = offset + i * size
        raw = tensor[start : start + size].view(torch.float16)
        meta = MemoryObjMetadata(
            shape=shape,
            dtype=torch.float16,
            address=start,
            phy_size=size,
            fmt=MemoryFormat.KV_2LTD,
            ref_count=1,
            shapes=[shape],
            dtypes=[torch.float16],
        )
        objs.append(TensorMemoryObj(raw, meta, parent_allocator=None))
    return objs


def key(i: int) -> ObjectKey:
    return ObjectKey(
        chunk_hash=ObjectKey.IntHash2Bytes(i), model_name="bench", kv_rank=0
    )


class Bench:
    """One adapter with ``slots`` source and destination batch buffers."""

    def __init__(self, cls, args, root: str, pool: str, size: int, slots: int):
        fields = dict(root=root, pool_id=pool, capacity_gb=args.capacity_gb)
        for name in ("num_workers", "io_threads", "open_segments"):
            if getattr(args, name) is not None:
                fields[name] = getattr(args, name)
        self.batch, self.size = args.batch, size
        per = slots * args.batch
        self.mm = mmap.mmap(-1, 2 * per * size)
        tensor = torch.frombuffer(self.mm, dtype=torch.uint8)
        slot = args.batch * size
        # The same bytes in every process: a peer pool's fill matches too.
        tensor[:slot].random_(0, 256, generator=torch.Generator().manual_seed(0))
        for s in range(1, slots):
            tensor[s * slot : (s + 1) * slot] = tensor[:slot]
        self.src = [make_objs(tensor, args.batch, size, s * slot) for s in range(slots)]
        self.dst = [
            make_objs(tensor, args.batch, size, (slots + s) * slot)
            for s in range(slots)
        ]
        desc = L1MemoryDesc(ptr=tensor.data_ptr(), size=tensor.nbytes, align_bytes=4096)
        self.make = lambda: cls(ManifestFsL2AdapterConfig(**fields), desc)
        self.adapter = self.make()
        self.poll = select.poll()
        self.fds = [self.adapter.get_store_event_fd(), self.adapter.get_load_event_fd()]
        for fd in self.fds:
            self.poll.register(fd, select.POLLIN)
        self.free = {"store": list(range(slots)), "load": list(range(slots))}
        self.running: dict = {}  # tid -> (op, slot, submit time)
        self.lat: dict = {"store": [], "load": []}
        self.hits = 0
        self.used: set = set()

    def submit(self, op: str, keys: list) -> None:
        slot = self.free[op].pop()
        objs = (self.src if op == "store" else self.dst)[slot]
        if op == "load":
            self.used.add(slot)
        tid = getattr(self.adapter, f"submit_{op}_task")(keys, objs)
        self.running[tid] = (op, slot, time.perf_counter())

    def reap(self) -> None:
        self.poll.poll(100)
        for fd in self.fds:
            try:
                consume_fd(fd)
            except BlockingIOError:
                pass
        now = time.perf_counter()
        done = []
        for tid, res in self.adapter.pop_completed_store_tasks().items():
            assert res.is_successful()
            done.append((tid, self.batch))
        for tid, (op, _, _) in list(self.running.items()):
            if op == "load":
                bitmap = self.adapter.query_load_result(tid)
                if bitmap is not None:
                    done.append((tid, bitmap.popcount()))
        for tid, hits in done:
            op, slot, t0 = self.running.pop(tid)
            self.lat[op].append(now - t0)
            self.free[op].append(slot)
            self.hits += hits

    def run(self, ops: list, inflight: int, gap_s: float = 0.0) -> None:
        """Run ``ops`` ((op, keys) pairs) with at most ``inflight`` out; with
        ``gap_s``, in rounds of ``inflight`` separated by idle time."""
        ops = list(ops)
        while ops or self.running:
            if not gap_s or not self.running:
                while ops and len(self.running) < inflight and self.free[ops[0][0]]:
                    self.submit(*ops.pop(0))
            self.reap()
            if gap_s and not self.running and ops:
                time.sleep(gap_s)

    def check(self) -> None:
        # Every source slot holds the same bytes; byte compare (float16 NaNs).
        for d in (self.dst[i] for i in self.used):
            for s, o in zip(self.src[0], d, strict=True):
                a, b = s.tensor.view(torch.uint8), o.tensor.view(torch.uint8)
                assert torch.equal(a, b)

    def close(self) -> None:
        self.adapter.close()


def batches(first: int, count: int, size: int) -> list:
    return [[key(first + b * size + i) for i in range(size)] for b in range(count)]


def measure(bench: Bench, ops: list, inflight: int, gap_s: float = 0.0) -> dict:
    t0, c0, th0 = time.perf_counter(), cpu_s(), thread_cpu()
    bench.lat = {"store": [], "load": []}
    bench.hits = 0
    bench.run(ops, inflight, gap_s)
    wall, cpu = time.perf_counter() - t0, cpu_s() - c0
    gib = bench.hits * bench.size / GiB
    out = {"gib_s": gib / wall, "cpu_s_gib": cpu / gib, "wall_s": wall}
    out["threads"] = by_group(th0, thread_cpu())
    for op, lat in bench.lat.items():
        if lat:
            lat = sorted(lat)
            for q in (10, 50, 90, 99):
                out[f"{op}_p{q}_ms"] = round(1000 * lat[q * (len(lat) - 1) // 100], 1)
            out[f"{op}_mean_ms"] = round(1000 * statistics.mean(lat), 1)
    status = bench.adapter.report_status()
    out["copies"] = {
        k: status[k] for k in ("unaligned_objects", "bounce_bytes") if k in status
    }
    return out


def mixed_ops(loadable: list, first_new: int, count: int, batch: int, pct: int) -> list:
    """``pct`` % stores of new keys, evenly spread, the rest loads of the
    ``loadable`` batches, round robin."""
    ops, loads = [], 0
    for i in range(count):
        if (i + 1) * pct // 100 > i * pct // 100:
            ops.append(("store", batches(first_new + i * batch, 1, batch)[0]))
        else:
            ops.append(("load", loadable[loads % len(loadable)]))
            loads += 1
    return ops


def fresh(root: str) -> None:
    shutil.rmtree(root, ignore_errors=True)
    os.makedirs(root)


def run_mode(name: str, args) -> dict:
    fresh(args.root)
    bench = Bench(IMPLS[name], args, args.root, "bench", args.size, args.inflight)
    try:
        if args.mode == "throughput":
            todo = batches(0, args.batches, args.batch)
            out = {
                "store": measure(bench, [("store", k) for k in todo], args.inflight),
                "load": measure(bench, [("load", k) for k in todo], args.inflight),
            }
        else:
            own = batches(0, args.preload, args.batch)
            bench.run([("store", k) for k in own], 4)
            loadable = own
            if args.peer_batches:
                # Another pool (p1, from 1 << 24): loads alternate own, peer.
                peer = batches(1 << 24, args.peer_batches, args.batch)
                fill_peer(args, bench, args.peer_batches * args.batch)
                loadable = [b for pair in zip(own, peer, strict=False) for b in pair]
            if args.mode == "lookup":
                return {"lookup": lookups(bench.adapter, loadable, args.batches)}
            ops = mixed_ops(loadable, 1 << 28, args.batches, args.batch, args.store_pct)
            gap = args.gap_ms / 1000 if args.mode == "gaps" else 0.0
            out = {"mixed": measure(bench, ops, args.inflight, gap)}
        bench.check()
        return out
    finally:
        bench.close()
        shutil.rmtree(args.root, ignore_errors=True)


def lookup_once(adapter, keys: list) -> list:
    tid = adapter.submit_lookup_and_lock_task(keys, LAYOUT)
    while (bitmap := adapter.query_lookup_and_lock_result(tid)) is None:
        time.sleep(0.0005)
    return [bitmap.test(i) for i in range(len(keys))]


def lookups(adapter, loadable: list, count: int) -> dict:
    """Latency of lookup tasks (submit to result) of stored batches."""
    fd = adapter.get_lookup_and_lock_event_fd()
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    lat = []
    for i in range(count):
        keys = loadable[i % len(loadable)]
        t0 = time.perf_counter()
        tid = adapter.submit_lookup_and_lock_task(keys, LAYOUT)
        while (bitmap := adapter.query_lookup_and_lock_result(tid)) is None:
            poll.poll(100)
            try:
                consume_fd(fd)
            except BlockingIOError:
                pass
        lat.append(time.perf_counter() - t0)
        assert bitmap.popcount() == len(keys)
    lat.sort()
    return {
        f"p{q}_ms": round(1000 * lat[q * (len(lat) - 1) // 100], 3)
        for q in (50, 90, 99)
    }


def fill_peer(args, bench: Bench, entries: int) -> None:
    """Fill pool p1 from a child process; wait until ``bench`` indexes it."""
    cmd = [sys.executable, __file__, "--mode", "fill", "--root", args.root]
    cmd += ["--size", str(args.size), "--entries", str(entries), "--pool", "p1"]
    cmd += ["--capacity-gb", str(args.capacity_gb), "--batch", str(args.batch)]
    subprocess.run(cmd, check=True)
    deadline = time.monotonic() + 120
    while bench.adapter.report_status()["peer_entries"] < entries:
        assert time.monotonic() < deadline, bench.adapter.report_status()
        time.sleep(0.1)


def fill(args) -> None:
    """Child of the index mode: fill one pool with the Rust adapter."""
    bench = Bench(IMPLS["rust"], args, args.root, args.pool, args.size, 4)
    try:
        n = args.entries // args.batch
        base = int(args.pool[1:]) << 24
        bench.run([("store", k) for k in batches(base, n, args.batch)], 4)
    finally:
        bench.close()


def index_mode(name: str, args) -> dict:
    fresh(args.root)
    bench = Bench(IMPLS[name], args, args.root, "p0", args.size, 4)
    try:
        time.sleep(1)
        rss0 = rss_mib()
        cmd = [sys.executable, __file__, "--mode", "fill", "--root", args.root]
        cmd += ["--size", str(args.size), "--entries", str(args.entries)]
        cmd += ["--capacity-gb", str(args.capacity_gb), "--batch", str(args.batch)]
        children = [subprocess.Popen(cmd + ["--pool", f"p{i}"]) for i in (1, 2, 3)]
        n = args.entries // args.batch
        own = n if args.own_pool else 0
        bench.run([("store", k) for k in batches(0, own, args.batch)], 4)
        for child in children:
            assert child.wait() == 0
        peers = 3 * n * args.batch
        deadline = time.monotonic() + 300
        while bench.adapter.report_status()["peer_entries"] < peers:
            assert time.monotonic() < deadline, bench.adapter.report_status()
            time.sleep(0.2)
        time.sleep(1)
        grown = rss_mib() - rss0
        # Freed but retained by malloc (index tables outgrown or replaced).
        ctypes.CDLL("libc.so.6").malloc_trim(0)
        trimmed = rss_mib() - rss0
        n_all = (3 * n + own) * args.batch
        out = {
            "entries": n_all,
            "rss_growth_mib": round(grown, 1),
            "bytes_per_entry": round(grown * (1 << 20) / n_all),
            "after_malloc_trim": round(trimmed * (1 << 20) / n_all),
        }
        # Restart: reopen, then until every pool's last batch is found.
        probe = [k for i in range(4) for k in batches(i << 24, n, args.batch)[-1:]]
        if not own:
            probe = probe[1:]
        bench.adapter.close()
        t0 = time.monotonic()
        bench.adapter = bench.make()
        out["reopen_s"] = round(time.monotonic() - t0, 2)
        while not all(all(lookup_once(bench.adapter, keys)) for keys in probe):
            assert time.monotonic() < t0 + 300
            time.sleep(0.01)
        out["restart_to_visible_s"] = round(time.monotonic() - t0, 2)
        return out
    finally:
        bench.close()
        shutil.rmtree(args.root, ignore_errors=True)


def delay_io(us: int, gibps: float) -> None:
    """Model a network filesystem's server for both adapters' object reads
    and writes, as the Rust connector's bench-delay feature does: objects
    pass one at a time, in arrival order, through a link of ``gibps``
    (0: unlimited), then wait about ``us`` (uniform from half to 1.5 times).
    """
    # First Party
    from lmcache_l2_plugins.manifest_fs import pool as pool_mod

    os.environ["MANIFEST_FS_BENCH_DELAY_US"] = str(us)
    os.environ["MANIFEST_FS_BENCH_GIBPS"] = str(gibps)
    link = threading.Lock()
    free = [0.0]

    def delayed(fn):
        def call(*args):
            done = time.monotonic()
            if gibps:
                with link:
                    free[0] = max(free[0], done) + args[2].length / (gibps * GiB)
                    done = free[0]
            done += random.uniform(0.5, 1.5) * us / 1e6
            time.sleep(max(0.0, done - time.monotonic()))
            return fn(*args)

        return call

    pool_mod.write_object = delayed(pool_mod.write_object)
    pool_mod._read_object = delayed(pool_mod._read_object)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", required=True)
    p.add_argument(
        "--mode",
        choices=["throughput", "gaps", "latency", "lookup", "index", "fill"],
        default="throughput",
    )
    p.add_argument("--size", type=int, default=4 << 20)
    p.add_argument("--batch", type=int, default=32)
    p.add_argument("--batches", type=int, default=32)
    p.add_argument("--preload", type=int, default=16)
    p.add_argument(
        "--peer-batches",
        type=int,
        default=0,
        help="gaps, latency: batches another pool stores first; loads alternate"
        " between own and its",
    )
    p.add_argument("--inflight", type=int, default=4)
    p.add_argument("--gap-ms", type=float, default=50)
    p.add_argument("--store-pct", type=int, default=50, help="gaps, latency")
    p.add_argument("--entries", type=int, default=8192, help="index: per pool")
    p.add_argument("--pool", default="p1", help="fill: the pool id")
    p.add_argument(
        "--own-pool", type=int, default=1, help="index: 0 = the reader stores nothing"
    )
    # Unset: the adapter's defaults, as the cluster runs use.
    p.add_argument("--num-workers", type=int)
    p.add_argument("--io-threads", type=int)
    p.add_argument("--open-segments", type=int)
    p.add_argument("--capacity-gb", type=float, default=32)
    p.add_argument("--repeat", type=int, default=2)
    p.add_argument("--impl", choices=["python", "rust", "both"], default="both")
    p.add_argument(
        "--io-delay-us",
        type=int,
        default=0,
        help="sleep about this (uniform from half to 1.5 times) before each object"
        " read or write, as a network round trip"
        " (Rust: needs a build with the bench-delay feature)",
    )
    p.add_argument(
        "--io-gibps",
        type=float,
        default=0,
        help="objects pass one at a time through a link of this bandwidth",
    )
    args = p.parse_args()
    if args.io_delay_us or args.io_gibps:
        delay_io(args.io_delay_us, args.io_gibps)
    if args.mode == "fill":
        fill(args)
        return
    names = list(IMPLS) if args.impl == "both" else [args.impl]
    print(vars(args), flush=True)
    for r in range(args.repeat):
        for name in names:
            fn = index_mode if args.mode == "index" else run_mode
            print(f"run {r} {name:6s} {fn(name, args)}", flush=True)


if __name__ == "__main__":
    main()
