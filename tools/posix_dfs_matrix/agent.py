# SPDX-License-Identifier: Apache-2.0
"""One emulated node of the posix_dfs FS matrix.

Runs inside a node's network namespace (see nx.sh) and executes JSON commands
read from stdin, one JSON reply per line on stdout. It composes the plugin the
way PosixDfsL2Adapter does (OwnerPool + register_pool + PeerSet), so every
read goes through the plugin's validated paths. Payload bytes are a pure
function of the object name, so any accepted read can be checked byte-exactly.

Side channel (host-local, not on the DFS): /dev/shm/lmcmatrix/<pool>.names gets
"name size t_publish" lines after each published store, so readers know names.
"""

# Standard
import errno
import fcntl
import hashlib
import json
import mmap
import os
import sys
import threading
import time
import traceback

# Third Party
import numpy as np

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.peers import PeerSet, register_pool
from lmcache_l2_plugins.posix_dfs import segment as seg_mod
from lmcache_l2_plugins.posix_dfs.pool import Clock, OwnerPool
from lmcache_l2_plugins.posix_dfs.segment import SegmentPeers, SegmentPool

FP = 7
PAGE = 4096
SIDE = os.environ.get("LMC_SIDE", "/dev/shm/lmcmatrix")
NODE = os.environ.get("LMCACHE_MATRIX_NODE", "?")


def content(name: str, n: int) -> bytes:
    seed = int.from_bytes(
        hashlib.blake2b(name.encode(), digest_size=8).digest(), "little"
    )
    return np.random.default_rng(seed).bytes(n)


class FrozenBoottime(Clock):
    """Fault injection: BOOTTIME never moves, so the reader's freshness check
    (I3) never refuses; only header and CRC validation (I1) remain."""

    def __init__(self) -> None:
        self.t = time.clock_gettime(time.CLOCK_BOOTTIME)

    def boottime(self) -> float:
        return self.t


def reorder_data_writes() -> None:
    """Fault injection: write data-file I/O one 4 KiB block at a time, last
    block first, so a header lands after its payload (as on a client that
    reorders buffered O_DIRECT writes). Log and super writes are unchanged."""
    real = fmt.pwrite_full

    def write(fd, bufs, offset, total):
        path = os.readlink("/proc/self/fd/%d" % fd)
        if "/data." not in path and "/seg." not in path:
            return real(fd, bufs, offset, total)
        blocks, off = [], offset
        for b in bufs:
            mv = memoryview(b)
            blocks += [(off + s, mv[s : s + PAGE]) for s in range(0, len(mv), PAGE)]
            off += len(mv)
        for o, mv in reversed(blocks):
            real(fd, [mv], o, len(mv))

    fmt.pwrite_full = write


def late_segment_data(delay_s: float = 0.05) -> None:
    """Fault injection (segment layout): a write returns after its header block;
    the payload lands ``delay_s`` later, so the PUT is published first (as on a
    client that buffers O_DIRECT writes)."""

    def write(fd, khash, e, src):
        hdr = fmt.aligned_buffer(PAGE)
        hdr[:] = seg_mod.encode_header(khash, e)
        fmt.pwrite_full(fd, [hdr], e.off, PAGE)
        data = bytes(src)

        def later():
            time.sleep(delay_s)
            buf = fmt.aligned_buffer(e.alloc - PAGE)
            buf[: len(data)] = data
            fmt.pwrite_full(fd, [buf], e.off + PAGE, e.alloc - PAGE)

        threading.Thread(target=later, daemon=True).start()

    seg_mod._write_object = write  # noqa: SLF001


class Buf:
    """Page-aligned view of n bytes with 0xA5 guard pages around it."""

    def __init__(self, n: int) -> None:
        self.n = n
        self.mm = mmap.mmap(-1, PAGE + fmt.round_up(max(n, 1), PAGE) + PAGE)
        self.mm[:] = b"\xa5" * len(self.mm)
        self.view = memoryview(self.mm)[PAGE : PAGE + n]

    def guard_ok(self) -> bool:
        a = np.frombuffer(self.mm, dtype=np.uint8)
        return bool((a[:PAGE] == 0xA5).all() and (a[PAGE + self.n :] == 0xA5).all())


def ename(err: OSError) -> str:
    return errno.errorcode.get(err.errno, str(err.errno))


class Node:
    def __init__(self) -> None:
        self.pool = None
        self.peers = None
        self.fds = {}
        self.loops = {}
        self.lock = threading.Lock()
        self.bg = {}
        os.makedirs(SIDE, exist_ok=True)

    # ---------------- pool lifecycle ----------------
    def open(
        self,
        root,
        pool_id,
        capacity_mb=64,
        slab_mb=16,
        nfiles=2,
        grace_s=2.0,
        lease_s=30.0,
        refresh_ms=100,
        own=True,
        peers=True,
        retry_s=0.0,
        heartbeat=True,
        manual_tick=False,
        freeze_boottime=False,
        reorder_writes=False,
        layout="extent",
        late_data=False,
    ):
        os.makedirs(root, exist_ok=True)
        if reorder_writes:
            reorder_data_writes()
        if late_data:
            late_segment_data()
        t0 = time.time()
        busy = 0
        while True:
            try:
                if own and layout == "segment":
                    self.pool = SegmentPool(
                        root,
                        pool_id,
                        capacity_bytes=capacity_mb << 20,
                        segment_bytes=slab_mb << 20,
                    )
                elif own:
                    self.pool = OwnerPool(
                        root,
                        pool_id,
                        capacity_bytes=capacity_mb << 20,
                        slab_bytes=slab_mb << 20,
                        nfiles=nfiles,
                        align_bytes=4096,
                        grace_s=grace_s,
                        lease_s=lease_s,
                        heartbeat=heartbeat,
                    )
                break
            except Exception as err:  # noqa: BLE001 - reported to the driver
                if type(err).__name__ == "PoolBusyError" and time.time() - t0 < retry_s:
                    busy += 1
                    time.sleep(0.5)
                    continue
                return {
                    "error": type(err).__name__,
                    "msg": str(err),
                    "busy": busy,
                    "waited_s": time.time() - t0,
                }
        if own:
            register_pool(root, pool_id)
        if peers:
            self.peers = (SegmentPeers if layout == "segment" else PeerSet)(
                root,
                pool_id,
                refresh_ms / 1000,
                clock=FrozenBoottime() if freeze_boottime else None,
                start=not manual_tick,
            )
        self.pool_id = pool_id
        out = {"ok": True, "busy": busy, "waited_s": time.time() - t0}
        if own:
            out.update(
                epoch=self.pool.epoch,
                recovered=len(self.pool.live()),
            )
        return out

    def close(self):
        self.stop_loops()
        if self.peers:
            self.peers.close()
        if self.pool:
            self.pool.close()
        self.pool = self.peers = None
        return {"ok": True}

    def status(self):
        out = {}
        if self.pool:
            out.update(self.pool.status())
            out["live"] = len(self.pool.live())
            out["usage"] = sum(e.alloc for _, _, e in self.pool.live())
        if self.peers:
            out.update(self.peers.status())
        return out

    # ---------------- store / delete ----------------
    def _store_batch(self, names, sizes):
        bufs, items = [], []
        for name, n in zip(names, sizes, strict=True):
            b = Buf(n)
            b.view[:] = content(name, n)
            bufs.append(b)
            items.append((fmt.key_hash(name), name, b.view, FP))
        try:
            stored, ok = self.pool.store(items)
        except Exception as err:  # noqa: BLE001
            return [], False, "%s: %s" % (type(err).__name__, err)
        t = time.time()
        with open(os.path.join(SIDE, self.pool_id + ".names"), "a") as f:
            for i, _ in stored:
                f.write("%s %d %.6f\n" % (names[i], sizes[i], t))
        return [names[i] for i, _ in stored], ok, None

    def store(self, names, sizes, batch=1):
        done, fails, errs = {}, 0, []
        for s in range(0, len(names), batch):
            got, ok, err = self._store_batch(names[s : s + batch], sizes[s : s + batch])
            t = time.time()
            for g in got:
                done[g] = t
            fails += 0 if ok else 1
            if err:
                errs.append(err)
        return {
            "stored": len(done),
            "t": done,
            "failed_batches": fails,
            "errors": errs[:5],
        }

    def store_loop(
        self, tag, prefix, size, batch=1, threads=1, max_count=10**9, rate_hz=0.0
    ):
        stop = threading.Event()
        stats = {"stored": 0, "failed": 0, "errors": [], "last_ok_t": None}
        ctr = [0]

        def run(tid):
            while not stop.is_set():
                with self.lock:
                    if stats["stored"] >= max_count:  # published objects, not attempts
                        return
                    base = ctr[0]
                    ctr[0] += batch
                names = ["%s:%d:%d" % (prefix, tid, base + j) for j in range(batch)]
                sizes = [size + (base + j) % 3 * 1000 for j in range(batch)]
                got, ok, err = self._store_batch(names, sizes)
                with self.lock:
                    stats["stored"] += len(got)
                    if got:
                        stats["last_ok_t"] = time.time()
                    if not ok:
                        stats["failed"] += 1
                    if err and len(stats["errors"]) < 10:
                        stats["errors"].append(err)
                if not ok:
                    time.sleep(0.05)
                if rate_hz:
                    time.sleep(1 / rate_hz)

        ts = [
            threading.Thread(target=run, args=(t,), daemon=True) for t in range(threads)
        ]
        for t in ts:
            t.start()
        self.loops[tag] = (stop, ts, stats)
        return {"ok": True}

    def loop_stats(self, tag):
        with self.lock:
            return dict(self.loops[tag][2])

    def stop_loop(self, tag, join_s=30):
        stop, ts, stats = self.loops.pop(tag)
        stop.set()
        for t in ts:
            t.join(join_s)
        return {**stats, "alive_threads": sum(t.is_alive() for t in ts)}

    def stop_loops(self):
        for tag in list(self.loops):
            self.stop_loop(tag)

    def delete(self, names):
        gone = self.pool.delete([fmt.key_hash(n) for n in names])
        return {"deleted": len(gone)}

    # ---------------- reads ----------------
    def _read_one(self, name, n):
        """('ok'|'wrong'|'guard'|miss reason, source)."""
        khash = fmt.key_hash(name)
        b = Buf(n)
        src = "own"
        e = self.pool.lookup(khash) if self.pool else None
        if e is not None:
            reason = self.pool.read(khash, e, b.view, FP, self.pool.clock.monotonic())
        else:
            src = "peer"
            reason = self.peers.read(khash, b.view, FP)
        if reason is not None:
            return reason, src
        if not b.guard_ok():
            return "guard", src
        return ("ok" if bytes(b.view) == content(name, n) else "wrong"), src

    def read(self, names, sizes):
        counts = {}
        for name, n in zip(names, sizes, strict=True):
            r, src = self._read_one(name, n)
            k = "%s_%s" % (src, r)
            counts[k] = counts.get(k, 0) + 1
        return {"counts": counts}

    def side_names(self, pool):
        try:
            with open(os.path.join(SIDE, pool + ".names")) as f:
                rows = [ln.split() for ln in f if ln.strip()]
        except FileNotFoundError:
            return []
        return [(r[0], int(r[1]), float(r[2])) for r in rows]

    def poll(self, pools, expect, timeout_s=30.0, interval_s=0.002):
        """Visibility: per peer object, time from publish to first lookup hit
        and to first validated load; byte-checks every accepted load. Names
        come from the side files, re-read while polling."""
        want = {}
        hit, loaded, counts = {}, {}, {}
        t_end = time.time() + timeout_s
        t_side = 0.0
        while len(loaded) < expect and time.time() < t_end:
            if time.time() - t_side > 0.02:
                t_side = time.time()
                for p in pools:
                    for name, n, t in self.side_names(p):
                        want[name] = (n, t)
            for name, (n, t) in want.items():
                if name in loaded:
                    continue
                khash = fmt.key_hash(name)
                if name not in hit:
                    if not self.peers.lookup(khash):
                        continue
                    hit[name] = time.time() - t
                r, _ = self._read_one(name, n)
                counts[r] = counts.get(r, 0) + 1
                if r in ("ok", "wrong", "guard"):
                    loaded[name] = time.time() - t
            time.sleep(interval_s)
        return {
            "want": len(want),
            "hit": len(hit),
            "loaded": len(loaded),
            "counts": counts,
            "lookup_delay": sorted(hit.values()),
            "load_delay": sorted(loaded.values()),
        }

    def race_owner(self, duration_s, live=24, size=262144, batch=2):
        """Store and delete in a tight loop so extents are reused right after G."""
        v = 0
        order = []
        t_end = time.time() + duration_s
        stats = {"stored": 0, "deleted": 0, "failed_batches": 0}
        vfile = os.path.join(SIDE, self.pool_id + ".v")
        while time.time() < t_end:
            names = ["race:%d" % (v + j) for j in range(batch)]
            got, ok, _ = self._store_batch(
                names, [size + (v + j) % 3 * 1000 for j in range(batch)]
            )
            if got:  # names advance only when published, so readers try real names
                v += batch
            stats["stored"] += len(got)
            stats["failed_batches"] += 0 if ok else 1
            order += got
            with open(vfile + ".tmp", "w") as f:
                f.write(str(v))
            os.replace(vfile + ".tmp", vfile)
            if len(order) > live:
                old, order = order[: len(order) - live], order[len(order) - live :]
                stats["deleted"] += self.delete(old)["deleted"]
            if not ok:
                time.sleep(0.01)
        st = self.pool.status()
        stats.update(
            {
                k: st.get(k)
                for k in (
                    "alloc_fail_quarantine",
                    "alloc_fail_other",
                    "store_errors",
                    "rotations",
                    "dropped_segments",
                    "copied_forward",
                )
            }
        )
        stats["final_v"] = v
        stats["fenced"] = st["fenced"]
        return stats

    def race_reader(self, owner, duration_s, window=48, size=262144):
        """Read the owner's recent names (live and recently deleted) as fast as possible."""  # noqa: E501
        vfile = os.path.join(SIDE, owner + ".v")
        counts = {}
        rng = np.random.default_rng(int(NODE) if NODE.isdigit() else 0)
        t_end = time.time() + duration_s
        attempts = 0
        while time.time() < t_end:
            try:
                with open(vfile) as f:
                    v = int(f.read() or 0)
            except (FileNotFoundError, ValueError):
                time.sleep(0.01)
                continue
            i = int(rng.integers(max(0, v - window), max(1, v)))
            name = "race:%d" % i
            n = size + i % 3 * 1000
            attempts += 1
            if not self.peers.lookup(fmt.key_hash(name)):
                counts["lookup_miss"] = counts.get("lookup_miss", 0) + 1
                # Read anyway: a stale index entry is exactly the dangerous case.
            r, _ = self._read_one(name, n)
            counts[r] = counts.get(r, 0) + 1
        return {"attempts": attempts, "counts": counts}

    # ---------------- FS probes ----------------
    def probe_odirect(self, dirpath):
        path = os.path.join(dirpath, "odirect.%s" % NODE)
        out = {}
        try:
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_DIRECT, 0o644)
        except OSError as err:
            return {"open": ename(err)}
        out["open"] = "ok"
        al = Buf(2 * PAGE)
        mm = mmap.mmap(-1, 3 * PAGE)
        unal = memoryview(mm)[1 : 1 + PAGE]
        cases = {
            "write_4k_aligned": lambda: os.pwritev(fd, [al.view[:PAGE]], 0),
            "write_512_len": lambda: os.pwritev(fd, [al.view[:512]], 0),
            "write_100_len": lambda: os.pwritev(fd, [al.view[:100]], 0),
            "write_off_512": lambda: os.pwritev(fd, [al.view[:PAGE]], 512),
            "write_off_100": lambda: os.pwritev(fd, [al.view[:PAGE]], 100),
            "write_unaligned_buf": lambda: os.pwritev(fd, [unal], 0),
            "read_4k_aligned": lambda: os.preadv(fd, [al.view[:PAGE]], 0),
            "read_100_len": lambda: os.preadv(fd, [al.view[:100]], 0),
            "read_off_100": lambda: os.preadv(fd, [al.view[:PAGE]], 100),
            "read_unaligned_buf": lambda: os.preadv(fd, [unal], 0),
            "read_past_eof": lambda: os.preadv(fd, [al.view[:PAGE]], 1 << 20),
        }
        for k, f in cases.items():
            try:
                out[k] = "ok:%d" % f()
            except OSError as err:
                out[k] = ename(err)
        try:
            os.posix_fallocate(fd, 0, 1 << 20)
            out["posix_fallocate"] = "ok"
        except OSError as err:
            out["posix_fallocate"] = ename(err)
        os.close(fd)
        os.unlink(path)
        return out

    def fopen(self, key, path, direct=False, create=False):
        flags = (
            os.O_RDWR | (os.O_CREAT if create else 0) | (os.O_DIRECT if direct else 0)
        )
        try:
            self.fds[key] = (os.open(path, flags, 0o644), direct)
            return {"ok": True}
        except OSError as err:
            return {"err": ename(err)}

    def fclose(self, key):
        fd, _ = self.fds.pop(key)
        try:
            os.close(fd)
            return {"ok": True}
        except OSError as err:
            return {"err": ename(err)}

    def pwrite(self, key, off, nbytes, byte, sync=False):
        fd, _ = self.fds[key]
        b = Buf(nbytes)
        b.view[:] = bytes([byte]) * nbytes
        try:
            n = os.pwritev(fd, [b.view], off)
            if sync:
                os.fdatasync(fd)
            return {"n": n, "t": time.time()}
        except OSError as err:
            return {"err": ename(err)}

    def pread(self, key, off, nbytes):
        fd, _ = self.fds[key]
        b = Buf(nbytes)
        try:
            n = os.preadv(fd, [b.view], off)
        except OSError as err:
            return {"err": ename(err)}
        vals = sorted(set(bytes(b.view[:n]))) if n else []
        return {"n": n, "bytes": vals[:4], "t": time.time()}

    def lockf(self, key):
        fd, _ = self.fds[key]
        try:
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return {"ok": True}
        except OSError as err:
            return {"err": ename(err)}

    def path_op(self, op, path, path2=None):
        try:
            if op == "stat":
                st = os.stat(path)
                return {"ino": st.st_ino, "size": st.st_size}
            if op == "rename":
                os.rename(path, path2)
            elif op == "unlink":
                os.unlink(path)
            elif op == "create":
                with open(path, "w") as f:
                    f.write("x")
            return {"ok": True, "t": time.time()}
        except OSError as err:
            return {"err": ename(err)}

    def wait_visible(self, path, timeout_s=120.0):
        t0 = time.time()
        errs = {}
        while time.time() - t0 < timeout_s:
            try:
                os.stat(path)
                return {"visible_after_s": time.time() - t0, "errs": errs}
            except OSError as err:
                errs[ename(err)] = errs.get(ename(err), 0) + 1
            time.sleep(0.01)
        return {"visible_after_s": None, "errs": errs}

    def mountstats(self, mnt):
        """NFS per-op counts of this node's mount, from /proc/self/mountstats."""
        ops, inside = {}, False
        with open("/proc/self/mountstats") as f:
            for ln in f:
                if ln.startswith("device "):
                    inside = (" mounted on %s " % mnt) in ln
                elif inside and ln.startswith("\t") and ":" in ln:
                    k, _, rest = ln.strip().partition(":")
                    parts = rest.split()
                    if k.isupper() and parts and parts[0].isdigit():
                        ops[k] = int(parts[0])
        return {"ops": ops}

    def pid(self):
        return {"pid": os.getpid()}

    def hb(self):
        self.pool.heartbeat()
        return {"ok": True}

    def tick(self, n=1):
        for _ in range(n):
            self.peers.tick()
        return {"ok": True}

    def join(self, tag, timeout_s=600):
        t, box = self.bg.pop(tag)
        t.join(timeout_s)
        return box[0] if box else {"exc": "timeout"}


def main() -> None:
    node = Node()
    for line in sys.stdin:
        if not line.strip():
            continue
        req = json.loads(line)
        cmd = req.pop("cmd")
        rid = req.pop("rid", None)
        tag = req.pop("bg", None)
        if tag is not None:
            box = []

            def run(cmd=cmd, req=req, box=box):
                try:
                    box.append(getattr(node, cmd)(**req))
                except Exception as err:  # noqa: BLE001
                    box.append(
                        {
                            "exc": type(err).__name__,
                            "msg": str(err),
                            "tb": traceback.format_exc()[-1500:],
                        }
                    )

            t = threading.Thread(target=run, daemon=True)
            t.start()
            node.bg[tag] = (t, box)
            sys.stdout.write(json.dumps({"started": tag, "rid": rid}) + "\n")
            sys.stdout.flush()
            continue
        try:
            out = getattr(node, cmd)(**req)
        except Exception as err:  # noqa: BLE001 - reported to the driver
            out = {
                "exc": type(err).__name__,
                "msg": str(err),
                "tb": traceback.format_exc()[-1500:],
            }
        if not isinstance(out, dict):
            out = {"value": out}
        out["rid"] = rid
        sys.stdout.write(json.dumps(out) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
