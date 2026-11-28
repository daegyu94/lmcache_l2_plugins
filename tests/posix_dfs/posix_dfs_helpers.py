# SPDX-License-Identifier: Apache-2.0
"""Helpers for the posix_dfs tests: fake clock, small pools, payloads, crashes,
simulated power loss."""

# Standard
import mmap
import os
import random
import shutil
import struct
import subprocess
import sys
import textwrap

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.pool import OwnerPool

MiB = 1 << 20
HERE = os.path.dirname(os.path.abspath(__file__))


class FakeClock:
    """Monotonic and boottime clocks that move only when told to."""

    def __init__(self) -> None:
        self.t = 1000.0

    def monotonic(self) -> float:
        return self.t

    def boottime(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def make_pool(
    root: str, clock=None, pool_id: str = "a", wait: bool = True, **kw
) -> OwnerPool:
    """Open a small pool: 8 slabs of 1 MiB in 2 files, G = 1 s, lease 6 s.

    After an unclean close the pool waits out the old owner's lease before it
    replays; with ``wait`` (and a fake clock) that wait is skipped through by
    advancing the clock and running one heartbeat.
    """
    args = dict(
        capacity_bytes=8 * MiB,
        slab_bytes=MiB,
        nfiles=2,
        align_bytes=4096,
        grace_s=1.0,
        lease_s=6.0,
        heartbeat=False,
    )
    args.update(kw)
    clock = clock or FakeClock()
    pool = OwnerPool(root, pool_id, clock=clock, **args)
    if wait and pool.recovering and isinstance(clock, FakeClock):
        clock.advance(pool.takeover_wait_s())
        pool.heartbeat()
    return pool


def payload(n: int, seed: int, aligned: bool = True) -> memoryview:
    """Deterministic bytes; page-aligned unless ``aligned`` is False."""
    data = random.Random(seed).randbytes(n)
    if not aligned:
        return memoryview(bytearray(b"\0" + data))[1:]
    mm = mmap.mmap(-1, max(fmt.round_up(n, mmap.PAGESIZE), mmap.PAGESIZE))
    mm[:n] = data
    return memoryview(mm)[:n]


def item(i: int, n: int, fp: int = 7, aligned: bool = True):
    """A store item ``(key_hash, storage_key, payload, fmt_fp)`` for key ``i``."""
    skey = "m@0@0@%064x" % i
    return fmt.key_hash(skey), skey, payload(n, i, aligned), fp


def read_back(pool: OwnerPool, it, fp=None) -> tuple:
    """Read an item back into a fresh buffer: ``(reason, bytes)``."""
    khash, _, src, item_fp = it
    e = pool.lookup(khash)
    if e is None:
        return "absent", None
    dst = payload(src.nbytes, 0)
    reason = pool.read(
        khash, e, dst, item_fp if fp is None else fp, pool.clock.monotonic()
    )
    return reason, bytes(dst)


def crash_child(root: str, body: str, timeout: float = 120) -> str:
    """Run ``body`` in a child process that then dies with ``os._exit(9)``.

    The child sees ``root``, these helpers and ``pool_mod``; nothing it opened
    is closed cleanly, as after ``kill -9``. Returns its stdout.
    """
    code = (
        "import os, sys\n"
        "sys.path.insert(0, %r)\n"
        "from posix_dfs_helpers import *\n"
        "from lmcache_l2_plugins.posix_dfs import pool as pool_mod\n"
        "root = %r\n"
        % (HERE, root)
        + textwrap.dedent(body)
        + "\nsys.stdout.flush()\nos._exit(9)\n"
    )
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    out = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )
    assert out.returncode == 9, out.stderr
    return out.stdout


# Simulated power loss: kill -9, then drop any subset of the unsynced writes.

POWER_CHILD = """
import random, struct
from lmcache_l2_plugins.posix_dfs import format as fmt

J = os.open(%(journal)r, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
real_write, real_sync = fmt.pwrite_full, os.fdatasync


def rec(kind, fd, off=0, data=b""):
    p = os.readlink("/proc/self/fd/%%d" %% fd).encode()
    os.write(J, struct.pack("<BHQI", kind, len(p), off, len(data)) + p + data)


def journaled_write(fd, bufs, offset, total):
    pre = fmt.aligned_buffer(total)
    n = os.preadv(fd, [pre], offset)
    rec(0, fd, offset, bytes(pre[:n]) + bytes(total - n))  # before the write
    real_write(fd, bufs, offset, total)


def journaled_sync(fd):
    real_sync(fd)
    rec(1, fd)  # only once the sync returned


fmt.pwrite_full = journaled_write
os.fdatasync = journaled_sync
hits = {}


def die(point):
    hits[point] = hits.get(point, 0) + 1
    if (point, hits[point]) == (%(point)r, %(nth)d):
        os._exit(9)


clock = FakeClock()
pool = make_pool(root, clock, capacity_bytes=4 << 20)
pool_mod.fault_hook = die
rng = random.Random(1)
live = []
for i in range(%(nops)d):
    if pool.store([item(i, size_of(i))])[1]:
        print("put", i, flush=True)
    live.append(i)
    if len(live) > 6:
        j = live.pop(rng.randrange(len(live)))
        if pool.delete([item(j, 1)[0]]):
            print("del", j, flush=True)
    clock.advance(0.3)  # G = 1 s: freed extents are reused a few stores later
    if i %% 7 == 0:
        pool.heartbeat()
    if i %% 23 == 22:
        pool.rotate()
"""


def read_journal(path: str) -> list:
    """Parse a power-loss journal: ``[("w", path, off, pre_image) | ("s", path)]``."""
    out = []
    with open(path, "rb") as f:
        data = f.read()
    pos = 0
    while pos < len(data):
        kind, plen, off, n = struct.unpack_from("<BHQI", data, pos)
        pos += struct.calcsize("<BHQI")
        p = data[pos : pos + plen].decode()
        pos += plen
        if kind == 0:
            out.append(("w", p, off, data[pos : pos + n]))
            pos += n
        else:
            out.append(("s", p))
    return out


def power_loss(
    journal: list, src_root: str, dst_root: str, p_lose: float, seed: int
) -> None:
    """Simulate a power loss of the pool in ``src_root``, written to ``dst_root``.

    Copies the pool, then reverts each 512 B sector of every unsynced write to
    its pre-image with probability ``p_lose``, newest write first, so a sector
    ends at some version it really had. Synced writes are kept.
    ``dst_root == src_root`` drops them in place, under open readers.
    """
    if dst_root != src_root:
        shutil.copytree(src_root, dst_root)
    last_sync = {}
    for n, r in enumerate(journal):
        if r[0] == "s":
            last_sync[r[1]] = n
    rng = random.Random(seed)
    for n in range(len(journal) - 1, -1, -1):
        r = journal[n]
        if r[0] != "w" or last_sync.get(r[1], -1) > n:
            continue
        _, path, off, pre = r
        if not os.path.exists(path):  # an old log the child already unlinked
            continue
        fd = os.open(dst_root + path[len(src_root) :], os.O_RDWR)
        try:
            for s in range(0, len(pre), 512):
                if rng.random() < p_lose:
                    os.pwrite(fd, pre[s : s + 512], off + s)
        finally:
            os.close(fd)


def size_of(i: int) -> int:
    """Object size of key ``i`` in the power-loss workload."""
    return 1000 + (i * 7919) % 200_000


def power_loss_child(root: str, journal: str, point: str, nth: int, nops: int):
    """Run the power-loss workload in a child that journals every write.

    The child stores ``nops`` keys (sizes ``size_of``), deletes so that freed
    extents are reused, heartbeats and rotates; before each ``pwrite_full`` it
    appends the pre-image to ``journal``, after each returned ``fdatasync`` a
    sync record. It dies at the ``nth`` hit of fault ``point`` (or at the end).

    Returns:
        ``(acked puts, acked deletes)`` as sets of key indexes.
    """
    out = crash_child(
        root,
        POWER_CHILD % {"journal": journal, "point": point, "nth": nth, "nops": nops},
    )
    ops = [ln.split() for ln in out.splitlines() if ln]
    return {int(i) for op, i in ops if op == "put"}, {
        int(i) for op, i in ops if op == "del"
    }
