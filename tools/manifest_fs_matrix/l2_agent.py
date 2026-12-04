# SPDX-License-Identifier: Apache-2.0
"""A long-lived L2 adapter in one node's netns, driven by JSON lines on stdin.

Commands: open {cfg, size, keys}, store {off, n}, lookup {off, n},
close. Keys are the l2 bench's (index -> key), so any adapter type works and
other nodes address the same keys. Replies are JSON lines with the time taken.
"""

# Standard
from typing import Any
import argparse
import gc
import json
import os
import sys
import time

# First Party
from lmcache.cli.commands.bench.l2_adapter_bench.data import (
    create_l1_memory_desc,
    make_aligned_tensor,
    make_memory_objects,
    make_object_keys,
    wait_eventfd,
)
from lmcache.v1.distributed.api import MemoryLayoutDesc
from lmcache.v1.platform import consume_fd
from lmcache.v1.distributed.l2_adapters import create_l2_adapter
from lmcache.v1.distributed.l2_adapters.config import parse_args_to_l2_adapters_config

LAYOUT = {0: MemoryLayoutDesc(shapes=[], dtypes=[])}
# Mixed sizes (prep mix=...): size class c of an instance's preloaded batches
# starts at own_off + c * MIX_SPAN (mixed.SPAN / 32), so a batch's offset
# tells its object size.
MIX_SPAN = 10_000_000 // 32


# CPython cyclic GC pauses of this process (all threads stop): generation
# and seconds per collection, recorded by a gc callback.
_GC: list = []
_GC_T0 = [0.0]


def _gc_cb(phase: str, info: dict) -> None:
    if phase == "start":
        _GC_T0[0] = time.perf_counter()
    else:
        _GC.append((info["generation"], time.perf_counter() - _GC_T0[0]))


gc.callbacks.append(_gc_cb)


def gc_summary(rows: list) -> dict:
    """Count, total and longest pause per generation, in ms."""
    out = {}
    for g in (0, 1, 2):
        ts = [t for gen, t in rows if gen == g]
        out["gen%d" % g] = {"n": len(ts), "total_ms": round(sum(ts) * 1000, 1),
                            "max_ms": round(max(ts) * 1000, 1) if ts else 0.0}
    out["over_100ms"] = sum(1 for _, t in rows if t > 0.1)
    return out


def content(idx: int, version: int, size: int) -> bytes:
    """Payload of key ``idx`` at ``version`` (put/check): distinct per key."""
    import numpy as np

    return np.random.default_rng([idx, version]).bytes(size)


def patched(idx: int, version: int, size: int, patches: dict | None) -> bytes:
    """``content`` with ``patches[str(idx)]`` ([[offset, hex bytes], ...]) applied."""
    data = content(idx, version, size)
    if not patches or str(idx) not in patches:
        return data
    buf = bytearray(data)
    for pos, hx in patches[str(idx)]:
        b = bytes.fromhex(hx)
        buf[pos:pos + len(b)] = b
    return bytes(buf)


class Node:
    def open(self, cfg: dict, size: int, keys: int, align: int) -> dict:
        self.size = size
        self.buf = make_aligned_tensor(size * keys, align)
        desc = create_l1_memory_desc(self.buf, align_bytes=align)
        acfg = parse_args_to_l2_adapters_config(
            argparse.Namespace(l2_adapter=[json.dumps(cfg)])
        ).adapters[0]
        t = time.monotonic()
        self.a = create_l2_adapter(acfg, l1_memory_desc=desc)
        return {"open_s": time.monotonic() - t}

    def store(self, off: int, n: int) -> dict:
        keys = make_object_keys(n, key_offset=off)
        objs = make_memory_objects(self.buf, n, self.size, 0)
        t = time.monotonic()
        tid = self.a.submit_store_task(keys, objs)
        while True:
            assert wait_eventfd(self.a.get_store_event_fd(), 120)
            done = self.a.pop_completed_store_tasks()
            if tid in done:
                return {"ok": done[tid].is_successful(), "s": time.monotonic() - t}

    def lookup(self, off: int, n: int) -> dict:
        keys = make_object_keys(n, key_offset=off)
        t = time.monotonic()
        tid = self.a.submit_lookup_and_lock_task(keys, LAYOUT)
        while True:
            assert wait_eventfd(self.a.get_lookup_and_lock_event_fd(), 120)
            bm = self.a.query_lookup_and_lock_result(tid)
            if bm is not None:
                break
        dt = time.monotonic() - t
        hits = [k for i, k in enumerate(keys) if bm.test(i)]
        if hits:
            self.a.submit_unlock(hits)
        return {"hit": len(hits), "s": dt}

    def put(self, off: int, n: int, version: int = 0, patches: dict | None = None) -> dict:
        """Store keys off..off+n-1 with ``patched(idx, version, size, patches)``."""
        import torch

        keys = make_object_keys(n, key_offset=off)
        objs = make_memory_objects(self.buf, n, self.size, 0)
        for i in range(n):
            self.buf[i * self.size:(i + 1) * self.size].copy_(
                torch.frombuffer(bytearray(patched(off + i, version, self.size, patches)), dtype=torch.uint8))
        t = time.monotonic()
        tid = self.a.submit_store_task(keys, objs)
        while True:
            assert wait_eventfd(self.a.get_store_event_fd(), 120)
            done = self.a.pop_completed_store_tasks()
            if tid in done:
                return {"ok": done[tid].is_successful(), "s": time.monotonic() - t}

    def check(self, off: int, n: int, version: int = 0, patches: dict | None = None) -> dict:
        """Lookup + load of keys off..off+n-1 (needs open keys >= 2n), each
        load compared with ``content(idx, version)``. Key indices by outcome:
        hit (lookup), ok / wrong (loaded bytes), load_miss (hit, not loaded)."""
        keys = make_object_keys(n, key_offset=off)
        t = time.monotonic()
        tid = self.a.submit_lookup_and_lock_task(keys, LAYOUT)
        while True:
            assert wait_eventfd(self.a.get_lookup_and_lock_event_fd(), 120)
            bm = self.a.query_lookup_and_lock_result(tid)
            if bm is not None:
                break
        hit = [i for i in range(n) if bm.test(i)]
        out: dict = {"hit": [off + i for i in hit], "ok": [], "wrong": [], "load_miss": []}
        if hit:
            objs = make_memory_objects(self.buf, len(hit), self.size, n * self.size)
            tid = self.a.submit_load_task([keys[i] for i in hit], objs)
            while True:
                assert wait_eventfd(self.a.get_load_event_fd(), 120)
                lb = self.a.query_load_result(tid)
                if lb is not None:
                    break
            self.a.submit_unlock([keys[i] for i in hit])
            for j, i in enumerate(hit):
                if not lb.test(j):
                    out["load_miss"].append(off + i)
                    continue
                got = self.buf[(n + j) * self.size:(n + j + 1) * self.size].numpy().tobytes()
                out["ok" if got == patched(off + i, version, self.size, patches) else "wrong"].append(off + i)
        out["s"] = time.monotonic() - t
        return out

    def drop(self, off: int, n: int) -> dict:
        """Delete keys off..off+n-1 (the adapter's delete)."""
        self.a.delete(make_object_keys(n, key_offset=off))
        return {}

    def mfs_entries(self, off: int, n: int) -> dict:
        """manifest_fs: the own index entry of keys off..off+n-1 (biterr)."""
        from lmcache.v1.distributed.key_codec import encode_storage_key
        from lmcache_l2_plugins.manifest_fs import format as fmt

        out = {}
        for i, k in enumerate(make_object_keys(n, key_offset=off)):
            kh = fmt.key_hash(encode_storage_key(k))
            e = self.a._pool.lookup(kh)
            if e is not None:
                out[off + i] = {"seg": list(e.seg), "off": e.off, "length": e.length, "fmt_fp": e.fmt_fp,
                                "crc": e.crc, "digest": e.digest.hex(), "khash": kh.hex(),
                                "path": os.path.join(self.a._pool.dir, fmt.seg_name(e.seg))}
        return out

    def mixed(
        self,
        tag: str,
        own_off: int,
        peer_offs: list,
        n: int,
        secs: float,
        lookup_every_s: float,
    ) -> dict:
        """For secs: store batches of n own keys back to back (one thread)
        while another thread looks up n keys of a peer in turn, every
        lookup_every_s: alternately a batch the peer has already stored (its
        progress is published in LMC_SIDE) and one it has not stored yet.
        Returns store GiB/s, lookup latencies (ms) of both kinds, and the hit
        ratio of the stored batches (what the fleet can reuse)."""
        import os
        import random
        import threading

        side = os.path.join(os.environ.get("LMC_SIDE", "/dev/shm/lmcmatrix"), "mixed")
        os.makedirs(side, exist_ok=True)
        stop = time.monotonic() + secs
        stored = [0]
        lat = {"stored": [], "new": []}
        hits = [0, 0]

        def progress(base: int) -> int:
            try:
                with open(os.path.join(side, "%s_%d" % (tag, base))) as f:
                    return int(f.read() or base)
            except (OSError, ValueError):
                return base

        def store_loop() -> None:
            off = own_off
            while time.monotonic() < stop:
                r = self.store(off, n)
                off += n
                if r["ok"]:
                    stored[0] += n
                    path = os.path.join(side, "%s_%d" % (tag, own_off))
                    with open(path + ".tmp", "w") as f:
                        f.write(str(off))
                    os.replace(path + ".tmp", path)

        def lookup_loop() -> None:
            k = 0
            rng = random.Random(own_off)
            while time.monotonic() < stop:
                base = peer_offs[k % len(peer_offs)]
                done = progress(base)
                if k % 2 == 0 and done - base >= n:
                    off = base + rng.randrange((done - base) // n) * n
                    r = self.lookup(off, n)
                    lat["stored"].append(r["s"] * 1000)
                    hits[0] += r["hit"]
                    hits[1] += n
                else:
                    r = self.lookup(done + 1000 * n, n)  # not stored yet
                    lat["new"].append(r["s"] * 1000)
                k += 1
                time.sleep(lookup_every_s)

        ts = [threading.Thread(target=store_loop), threading.Thread(target=lookup_loop)]
        t0 = time.monotonic()
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        dt = time.monotonic() - t0

        def pct(xs: list, q: float):
            xs = sorted(xs)
            return round(xs[min(len(xs) - 1, int(q * len(xs)))], 3) if xs else None

        all_lat = lat["stored"] + lat["new"]
        return {
            "store_gibps": round(stored[0] * self.size / dt / (1 << 30), 3),
            "lookups": len(all_lat),
            "lookup_p50_ms": pct(all_lat, 0.5),
            "lookup_p99_ms": pct(all_lat, 0.99),
            "stored_p50_ms": pct(lat["stored"], 0.5),
            "new_p50_ms": pct(lat["new"], 0.5),
            "lookup_max_ms": round(max(all_lat), 3) if all_lat else None,
            "hit_ratio": round(hits[0] / hits[1], 3) if hits[1] else None,
        }

    # -- store/load mix (ratio.py) -----------------------------------------

    def _io(self) -> None:
        """One completion thread for the three eventfds (one poll): results
        go to the waiter registered for the task id."""
        import select
        import threading

        a = self.a
        self._lk = threading.Lock()
        self._waiters: dict = {}
        self._orphans: dict = {}
        self._stop_io = threading.Event()
        fds = {
            a.get_store_event_fd(): "store",
            a.get_lookup_and_lock_event_fd(): "lookup",
            a.get_load_event_fd(): "load",
        }
        poller = select.poll()
        for fd in fds:
            poller.register(fd, select.POLLIN)

        def run() -> None:
            while not self._stop_io.is_set():
                for fd, _ in poller.poll(50):
                    consume_fd(fd)
                    kind = fds[fd]
                    with self._lk:
                        if kind == "store":
                            for tid, r in a.pop_completed_store_tasks().items():
                                w = self._waiters.pop(("store", tid), None)
                                if w is None:
                                    self._orphans[tid] = r
                                else:
                                    w[1] = r
                                    w[0].set()
                            continue
                        q = a.query_lookup_and_lock_result if kind == "lookup" else a.query_load_result
                        for k in [k for k in self._waiters if k[0] == kind]:
                            r = q(k[1])
                            if r is not None:
                                w = self._waiters.pop(k)
                                w[1] = r
                                w[0].set()

        self._io_thread = threading.Thread(target=run, daemon=True)
        self._io_thread.start()

    def _call(self, kind: str, fn) -> Any:
        import threading

        ev = threading.Event()
        with self._lk:
            tid = fn()
            if kind == "store" and tid in self._orphans:
                return self._orphans.pop(tid)
            w = self._waiters[(kind, tid)] = [ev, None]
        if not ev.wait(120):
            raise TimeoutError("%s task %d did not complete in 120 s" % (kind, tid))
        return w[1]

    def prep(self, n: int, workers: int, mix: list | None = None) -> dict:
        """Per worker: store objects and load buffers built once (outside the
        measured window); the completion thread. ``mix``: object sizes in
        bytes, worker w uses mix[w % len(mix)] with batches of about the same
        bytes (n x open's size)."""
        size = self.size
        self._n, self._workers = n, workers
        self._classes = sorted(set(mix)) if mix else [size]
        self._wsize = [mix[w % len(mix)] for w in range(workers)] if mix else [size] * workers
        self._wn = [max(1, n * size // s) for s in self._wsize]
        self._sobj, self._lobj, off = [], [], 0
        for s, k in zip(self._wsize, self._wn):
            self._sobj.append(make_memory_objects(self.buf, k, s, off))
            self._lobj.append(make_memory_objects(self.buf, k, s, off + k * s, fill_offset=1))
            off += 2 * k * s
        assert off <= self.buf.numel(), "mixed batches exceed the buffer"
        self._io()
        return {}

    def _cls(self, off: int) -> int:
        """Size class of a preloaded batch (0 without a mix)."""
        return (off % 10_000_000) // MIX_SPAN if len(self._classes) > 1 else 0

    def _n_of(self, off: int) -> int:
        return max(1, self._n * self.size // self._classes[self._cls(off)])

    def preload(self, own_off: int, batches: int) -> dict:
        """Store ``batches`` own batches; returns the offsets that succeeded."""
        ok = []
        for c, s in enumerate(self._classes):  # one class without a mix
            w = self._wsize.index(s)
            n = self._wn[w]
            for b in range(batches):
                off = own_off + c * MIX_SPAN + b * n
                r = self._call("store", lambda off=off, n=n, w=w: self.a.submit_store_task(
                    make_object_keys(n, key_offset=off), self._sobj[w]))
                if r is not None and r.is_successful():
                    ok.append(off)
        return {"ok": ok}

    def ready(self, offs: list, timeout: float = 60.0) -> dict:
        """Wait until every batch in ``offs`` is found (own and peers indexed)."""
        t0 = time.monotonic()
        pending = list(offs)
        while pending and time.monotonic() - t0 < timeout:
            left = []
            for off in pending:
                n = self._n_of(off)
                keys = make_object_keys(n, key_offset=off)
                bm = self._call("lookup", lambda keys=keys: self.a.submit_lookup_and_lock_task(keys, LAYOUT))
                hits = [k for i, k in enumerate(keys) if bm is not None and bm.test(i)]
                if hits:
                    self.a.submit_unlock(hits)
                if len(hits) < n:
                    left.append(off)
            pending = left
            if pending:
                time.sleep(0.05)
        return {"missing": len(pending), "s": round(time.monotonic() - t0, 3)}

    def ratio_open(
        self, read_offs: list, new_off: int, secs: float, store_frac: float,
        start_at: float, seed: int, rate_hz: float,
    ) -> dict:
        """Open loop: batches arrive at a fixed ``rate_hz`` (evenly spaced,
        random phase) for ``secs``, whatever the tier's speed; a store with
        probability store_frac, else lookup + load + unlock of a random
        ``read_offs`` batch. Each runs on one of the prepared worker buffers;
        an arrival with no free buffer waits for one. Latency counts from the
        arrival, so queueing is included (no coordinated omission). Same
        result shape as ``ratio``, plus ``late`` (arrivals that waited for a
        buffer). Not for --mix-kb runs."""
        import queue
        import random
        import threading

        a = self.a
        lock = threading.Lock()
        nxt = [new_off]
        c = {k: 0 for k in ("store_tries", "store_ok_keys", "store_fail", "load_tries",
                             "keys_asked", "lookup_hits", "loaded", "store_bytes", "load_bytes",
                             "own_asked", "own_loaded", "late")}
        lat: dict = {"store": [], "load": []}
        errors: list = []
        free: queue.Queue = queue.Queue()
        for w in range(self._workers):
            free.put(w)
        rng = random.Random(seed)

        def one(t_arr: float, is_store: bool, off: int) -> None:
            try:
                try:
                    w = free.get_nowait()
                except queue.Empty:
                    with lock:
                        c["late"] += 1
                    w = free.get()
                n, s = self._wn[w], self._wsize[w]
                try:
                    if is_store:
                        keys = make_object_keys(n, key_offset=off)
                        r = self._call("store", lambda: a.submit_store_task(keys, self._sobj[w]))
                        ok = r is not None and r.is_successful()
                        with lock:
                            c["store_tries"] += 1
                            c["store_ok_keys"] += n if ok else 0
                            c["store_bytes"] += n * s if ok else 0
                            c["store_fail"] += 0 if ok else 1
                            lat["store"].append(time.monotonic() - t_arr)
                        return
                    keys = make_object_keys(n, key_offset=off)
                    bm = self._call("lookup", lambda: a.submit_lookup_and_lock_task(keys, LAYOUT))
                    found = [k for i, k in enumerate(keys) if bm is not None and bm.test(i)]
                    loaded = 0
                    if found:
                        lb = self._call("load", lambda: a.submit_load_task(found, self._lobj[w][: len(found)]))
                        loaded = sum(1 for i in range(len(found)) if lb is not None and lb.test(i))
                        a.submit_unlock(found)
                    with lock:
                        c["load_tries"] += 1
                        c["keys_asked"] += n
                        c["lookup_hits"] += len(found)
                        c["loaded"] += loaded
                        c["load_bytes"] += loaded * s
                        if off // 10_000_000 == new_off // 10_000_000:  # mixed.SPAN: own batch
                            c["own_asked"] += n
                            c["own_loaded"] += loaded
                        lat["load"].append(time.monotonic() - t_arr)
                finally:
                    free.put(w)
            except Exception as e:  # reported; the run fails
                with lock:
                    errors.append(repr(e))

        import resource

        while time.time() < start_at:
            time.sleep(min(0.01, max(0.0, start_at - time.time())))
        r0 = resource.getrusage(resource.RUSAGE_SELF)
        period = 1.0 / rate_hz
        t0 = time.monotonic() + rng.random() * period
        ts = []
        k = 0
        while t0 + k * period < t0 + secs:
            t_arr = t0 + k * period
            d = t_arr - time.monotonic()
            if d > 0:
                time.sleep(d)
            if rng.random() < store_frac:
                with lock:
                    off = nxt[0]
                    nxt[0] += self._wn[0]
                args = (t_arr, True, off)
            else:
                args = (t_arr, False, rng.choice(read_offs))
            t = threading.Thread(target=one, args=args, daemon=True)
            t.start()
            ts.append(t)
            k += 1
        deadline = time.monotonic() + 150
        for t in ts:
            t.join(max(0.0, deadline - time.monotonic()))
        r1 = resource.getrusage(resource.RUSAGE_SELF)
        cpu_s = (r1.ru_utime - r0.ru_utime) + (r1.ru_stime - r0.ru_stime)
        return {
            "counts": c, "errors": errors, "stuck_workers": sum(1 for t in ts if t.is_alive()),
            "cpu_s": round(cpu_s, 2), "arrivals": k,
            "store_bytes": c["store_bytes"], "load_bytes": c["load_bytes"],
            "lat_store_ms": [round(x * 1000, 3) for x in lat["store"]],
            "lat_load_ms": [round(x * 1000, 3) for x in lat["load"]],
        }

    def ratio(
        self, read_offs: list, new_off: int, secs: float, store_frac: float,
        start_at: float, seed: int,
    ) -> dict:
        """Closed loop from wall-clock ``start_at`` for ``secs``: each worker
        issues batches; a store of new own keys with probability store_frac,
        else lookup + load + unlock of a batch drawn uniformly from the fixed
        ``read_offs`` (all instances' preloaded batches). Raw counts and
        latency samples are returned; a task that does not complete fails
        the run (TimeoutError)."""
        import random
        import threading

        n, a, size = self._n, self.a, self.size
        lock = threading.Lock()
        nxt = [new_off]
        c = {k: 0 for k in ("store_tries", "store_ok_keys", "store_fail", "load_tries",
                             "keys_asked", "lookup_hits", "loaded", "store_bytes", "load_bytes",
                             "own_asked", "own_loaded")}
        lat: dict = {"store": [], "load": []}
        errors: list = []
        end = start_at + secs

        def worker(w: int) -> None:
            rng = random.Random(seed * 1000 + w)
            n, s = self._wn[w], self._wsize[w]
            cls = self._classes.index(s)
            offs = [o for o in read_offs if self._cls(o) == cls]
            try:
                while time.time() < end:
                    t = time.monotonic()
                    if rng.random() < store_frac:
                        with lock:
                            off = nxt[0]
                            nxt[0] += n
                        keys = make_object_keys(n, key_offset=off)
                        r = self._call("store", lambda: a.submit_store_task(keys, self._sobj[w]))
                        ok = r is not None and r.is_successful()
                        with lock:
                            c["store_tries"] += 1
                            c["store_ok_keys"] += n if ok else 0
                            c["store_bytes"] += n * s if ok else 0
                            c["store_fail"] += 0 if ok else 1
                            lat["store"].append(time.monotonic() - t)
                        continue
                    off = rng.choice(offs)
                    keys = make_object_keys(n, key_offset=off)
                    bm = self._call("lookup", lambda: a.submit_lookup_and_lock_task(keys, LAYOUT))
                    found = [k for i, k in enumerate(keys) if bm is not None and bm.test(i)]
                    loaded = 0
                    if found:
                        objs = self._lobj[w][: len(found)]
                        lb = self._call("load", lambda: a.submit_load_task(found, objs))
                        loaded = sum(1 for i in range(len(found)) if lb is not None and lb.test(i))
                        a.submit_unlock(found)
                    with lock:
                        c["load_tries"] += 1
                        c["keys_asked"] += n
                        c["lookup_hits"] += len(found)
                        c["loaded"] += loaded
                        c["load_bytes"] += loaded * s
                        if off // 10_000_000 == new_off // 10_000_000:  # mixed.SPAN: own batch
                            c["own_asked"] += n
                            c["own_loaded"] += loaded
                        lat["load"].append(time.monotonic() - t)
            except Exception as e:  # reported; the run fails
                with lock:
                    errors.append(repr(e))

        import resource

        while time.time() < start_at:
            time.sleep(min(0.01, max(0.0, start_at - time.time())))
        r0 = resource.getrusage(resource.RUSAGE_SELF)
        ts = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(self._workers)]
        for t in ts:
            t.start()
        for t in ts:
            t.join(secs + 150)
        r1 = resource.getrusage(resource.RUSAGE_SELF)
        cpu_s = (r1.ru_utime - r0.ru_utime) + (r1.ru_stime - r0.ru_stime)
        alive = sum(1 for t in ts if t.is_alive())
        return {
            "counts": c, "errors": errors, "stuck_workers": alive, "cpu_s": round(cpu_s, 2),
            "store_bytes": c["store_bytes"], "load_bytes": c["load_bytes"],
            "lat_store_ms": [round(x * 1000, 3) for x in lat["store"]],
            "lat_load_ms": [round(x * 1000, 3) for x in lat["load"]],
        }

    # -- capacity sensitivity (capsweep.py) ---------------------------------

    def fill(self, own_off: int, batches: int) -> dict:
        """Store ``batches`` own batches with every prepared worker; returns
        the offsets that succeeded."""
        import threading

        n, lock, nxt, ok, lat = self._n, threading.Lock(), [0], [], []

        def worker(w: int) -> None:
            while True:
                with lock:
                    b = nxt[0]
                    nxt[0] += 1
                if b >= batches:
                    return
                off = own_off + b * n
                keys = make_object_keys(n, key_offset=off)
                t0 = time.monotonic()
                r = self._call("store", lambda: self.a.submit_store_task(keys, self._sobj[w]))
                with lock:
                    lat.append(time.monotonic() - t0)
                    if r is not None and r.is_successful():
                        ok.append(off)

        t = time.monotonic()
        del _GC[:]
        ts = [threading.Thread(target=worker, args=(w,)) for w in range(self._workers)]
        for x in ts:
            x.start()
        for x in ts:
            x.join()
        lat.sort()
        ms = lambda q: round(lat[min(len(lat) - 1, int(q * len(lat)))] * 1000, 1) if lat else None  # noqa: E731
        return {"ok": sorted(ok), "s": round(time.monotonic() - t, 2),
                "store_p50_ms": ms(0.5), "store_p99_ms": ms(0.99), "store_max_ms": ms(1.0),
                "gc": gc_summary(list(_GC))}

    def lookup_lat(self, offs: list, reps: int, seed: int) -> dict:
        """Lookup latency of ``reps`` batches drawn from ``offs`` (ms)."""
        import random

        rng, n, lat, hits = random.Random(seed), self._n, [], 0
        for _ in range(reps):
            keys = make_object_keys(n, key_offset=rng.choice(offs))
            t = time.monotonic()
            bm = self._call("lookup", lambda: self.a.submit_lookup_and_lock_task(keys, LAYOUT))
            lat.append((time.monotonic() - t) * 1000)
            found = [k for i, k in enumerate(keys) if bm is not None and bm.test(i)]
            hits += len(found)
            if found:
                self.a.submit_unlock(found)
        lat.sort()
        return {"p50": round(lat[len(lat) // 2], 3), "p99": round(lat[int(len(lat) * 0.99)], 3),
                "hit": hits / (reps * n)}

    def cpu(self) -> dict:
        """Process CPU seconds so far (adapter threads included)."""
        import resource

        r = resource.getrusage(resource.RUSAGE_SELF)
        return {"cpu_s": r.ru_utime + r.ru_stime}

    def nocheck(self) -> dict:
        """Diagnostics only: accept every manifest_fs read without its payload
        checks (the read itself is unchanged). Never for a correctness run."""
        from lmcache_l2_plugins.manifest_fs import pool as mpool

        class _Same:
            def __eq__(self, other):
                return True

            def __ne__(self, other):
                return False

        same = _Same()
        mpool.fmt.payload_checks_parts = lambda *a, **k: same
        return {"nocheck": True}

    def rss(self) -> dict:
        """Resident set size (MiB), open fds and threads of this process."""
        import resource

        ru = resource.getrusage(resource.RUSAGE_SELF)
        out = {"fds": len(os.listdir("/proc/self/fd")), "cpu_s": ru.ru_utime + ru.ru_stime}
        with open("/proc/self/status") as f:
            for ln in f:
                if ln.startswith("VmRSS:"):
                    out["rss_mib"] = int(ln.split()[1]) / 1024
                elif ln.startswith("Threads:"):
                    out["threads"] = int(ln.split()[1])
        return out

    def close(self) -> dict:
        self.a.close()
        return {}


def main() -> None:
    node = Node()
    for line in sys.stdin:
        req = json.loads(line)
        cmd = req.pop("cmd")
        try:
            out = getattr(node, cmd)(**req)
        except Exception as e:  # reported to the driver
            out = {"exc": repr(e)}
        print(json.dumps(out), flush=True)
        if cmd == "close":
            break


if __name__ == "__main__":
    main()
