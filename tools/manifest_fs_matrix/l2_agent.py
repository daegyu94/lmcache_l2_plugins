# SPDX-License-Identifier: Apache-2.0
"""A long-lived L2 adapter in one node's netns, driven by JSON lines on stdin.

Commands: open {cfg, size, keys}, store {off, n}, lookup {off, n},
close. Keys are the l2 bench's (index -> key), so any adapter type works and
other nodes address the same keys. Replies are JSON lines with the time taken.
"""

# Standard
from typing import Any
import argparse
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

    def prep(self, n: int, workers: int) -> dict:
        """Per worker: store objects and load buffers built once (outside the
        measured window); the completion thread."""
        size = self.size
        self._n, self._workers = n, workers
        self._sobj = [make_memory_objects(self.buf, n, size, (2 * w) * n * size) for w in range(workers)]
        self._lobj = [make_memory_objects(self.buf, n, size, (2 * w + 1) * n * size, fill_offset=1) for w in range(workers)]
        self._io()
        return {}

    def preload(self, own_off: int, batches: int) -> dict:
        """Store ``batches`` own batches; returns the offsets that succeeded."""
        n, ok = self._n, []
        for b in range(batches):
            off = own_off + b * n
            r = self._call("store", lambda off=off: self.a.submit_store_task(make_object_keys(n, key_offset=off), self._sobj[0]))
            if r is not None and r.is_successful():
                ok.append(off)
        return {"ok": ok}

    def ready(self, offs: list, timeout: float = 60.0) -> dict:
        """Wait until every batch in ``offs`` is found (own and peers indexed)."""
        n, t0 = self._n, time.monotonic()
        pending = list(offs)
        while pending and time.monotonic() - t0 < timeout:
            left = []
            for off in pending:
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
                             "keys_asked", "lookup_hits", "loaded")}
        lat: dict = {"store": [], "load": []}
        errors: list = []
        end = start_at + secs

        def worker(w: int) -> None:
            rng = random.Random(seed * 1000 + w)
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
                            c["store_fail"] += 0 if ok else 1
                            lat["store"].append(time.monotonic() - t)
                        continue
                    off = rng.choice(read_offs)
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
            "store_bytes": c["store_ok_keys"] * size, "load_bytes": c["loaded"] * size,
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
        ts = [threading.Thread(target=worker, args=(w,)) for w in range(self._workers)]
        for x in ts:
            x.start()
        for x in ts:
            x.join()
        lat.sort()
        ms = lambda q: round(lat[min(len(lat) - 1, int(q * len(lat)))] * 1000, 1) if lat else None  # noqa: E731
        return {"ok": sorted(ok), "s": round(time.monotonic() - t, 2),
                "store_p50_ms": ms(0.5), "store_p99_ms": ms(0.99), "store_max_ms": ms(1.0)}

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
        """Resident set size of this process (MiB)."""
        with open("/proc/self/status") as f:
            for ln in f:
                if ln.startswith("VmRSS:"):
                    return {"rss_mib": int(ln.split()[1]) / 1024}
        return {}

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
