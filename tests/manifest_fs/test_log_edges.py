# SPDX-License-Identifier: Apache-2.0
"""Durability and ownership edges of the owner pool: no thread to start, short
reads, equal epochs, order across restarts, and a kill at any syscall."""

# Standard
import errno
import os
import random
import shutil
import subprocess
import sys
import threading
import time

# Third Party
from engines import pool_mod
from manifest_fs_helpers import (
    HERE,
    QUARTER,
    crash_child,
    item,
    key_index,
    make_pool,
    pool_files,
    power_loss,
    read_back,
    read_journal,
    read_super_of,
)
from native_seams import LOG, SEG as SEG_FILE, SUPER, in_rotation_thread
import diskfmt as fmt
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.native import PeerSet

FULL = 12


def keys_of(pool) -> set:
    return {key_index(s) for _, s, _ in pool.live()}


def put(pool, ids, n=QUARTER) -> None:
    assert pool.store([item(i, n) for i in ids])[1]


def test_a_recovery_rotation_that_outlives_close_releases_the_pool(
    root, monkeypatch, io_plan
):
    """store() after a log error rotates under the log lock itself, outside
    commit(): when close() gave up on that lock, nobody releases the pool."""
    monkeypatch.setattr(pool_mod, "CLOSE_LOG_WAIT_S", 0.2)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    put(pool, [0])
    # The append and the rotation that follows it fail: log_error is set.
    io_plan.fail("pwrite", LOG, times=2)
    assert pool.store([item(1, 9000)]) == ([], False)
    assert pool.log_error
    hang = io_plan.block("pwrite", LOG)
    out = []
    t = threading.Thread(target=lambda: out.append(pool.store([item(2, 9000)])))
    t.start()
    assert hang.entered.wait(10)
    pool.close()
    hang.release.set()
    t.join(10)
    assert not t.is_alive() and out == [([], False)]
    make_pool(root).close()  # PoolBusyError: owned until the process ends


NO_THREADS = """
import resource
pool = make_pool(root, object_reuse=True)
for i in range(12):
    assert pool.store([item(i, QUARTER)])[1]
soft, hard = resource.getrlimit(resource.RLIMIT_NPROC)
resource.setrlimit(resource.RLIMIT_NPROC, (1, hard))
try:
    print("first", pool.store([item(50, QUARTER)])[1])
except BaseException as e:
    print("first", type(e).__name__, e)
resource.setrlimit(resource.RLIMIT_NPROC, (soft, hard))
"""


def test_a_commit_without_a_thread_leaves_its_key_storable(root):
    """thread::scope().spawn would panic on EAGAIN."""
    out = crash_child(
        root,
        NO_THREADS
        + """
print("again", pool.store([item(50, QUARTER)])[1])
""",
    )
    assert "again True" in out, out


def test_a_commit_without_a_thread_loses_no_del(root):
    """The DELs it took from the queue are in no log, yet the log goes on: the
    next PUT over such a range is acknowledged, and a replay finds two objects
    in one place."""
    out = crash_child(
        root,
        """
        import resource, threading
        import native_seams
        plan = native_seams.IoPlan()
        native_seams.arm(plan)
        pool = make_pool(root, object_reuse=True, peer_lag_s=0.0, write_threads=2)
        for i in range(12):
            assert pool.store([item(i, QUARTER)])[1]
        hang = plan.block("pwrite", native_seams.SEG)
        t = threading.Thread(
            target=lambda: print("x", pool.store([item(50, QUARTER)])[1])
        )
        t.start()  # overwrites object 0, whose DEL waits for the next append
        assert hang.entered.wait(10)
        soft, hard = resource.getrlimit(resource.RLIMIT_NPROC)
        resource.setrlimit(resource.RLIMIT_NPROC, (1, hard))
        try:
            pool.store([item(51, QUARTER)])
        except RuntimeError as e:
            print(e)
        resource.setrlimit(resource.RLIMIT_NPROC, (soft, hard))
        hang.release.set()
        t.join()
        """,
    )
    assert "x True" in out, out
    pool = make_pool(root, object_reuse=True)
    at = {}
    for _, s, e in pool.live():
        at.setdefault((e.seg, e.off), []).append(key_index(s))
    pool.close()
    assert not [ks for ks in at.values() if len(ks) > 1]


def test_a_drop_without_a_thread_does_not_stop_later_evictions(root):
    """Default mode. The panic poisons the evict mutex."""
    out = crash_child(
        root,
        """
        import resource
        pool = make_pool(root)
        for i in range(12):
            assert pool.store([item(i, QUARTER)])[1]
        soft, hard = resource.getrlimit(resource.RLIMIT_NPROC)
        resource.setrlimit(resource.RLIMIT_NPROC, (1, hard))
        try:
            pool.store([item(50, QUARTER)])
        except RuntimeError as e:
            print(e)
        resource.setrlimit(resource.RLIMIT_NPROC, (soft, hard))
        ok = 0
        for i in range(60, 80):
            try:
                ok += pool.store([item(i, QUARTER)])[1]
            except RuntimeError as e:
                last = e
        print("ok", ok, "" if ok else last)
        """,
    )
    assert "ok 20" in out, out


@pytest.mark.parametrize("restart", [False, True])
def test_a_restart_keeps_the_order_within_a_batch(root, restart):
    """7.1 step 4: a batch loses its last keys first, also after a restart."""
    pool = make_pool(root, object_reuse=True)
    put(pool, range(4))
    put(pool, range(4, 8))
    put(pool, range(8, 12))
    if restart:
        pool.close()
        pool = make_pool(root, object_reuse=True)
    put(pool, [50])
    left = keys_of(pool)
    pool.close()
    assert 0 in left and 3 not in left, sorted(left)


def test_an_equal_epoch_owner_stops_a_reusing_one(root):
    """Two starts without a working fcntl lock can pick the same epoch
    (still_owner compares nonces for that); the check beside an append and
    the one before a super write compare epochs only."""
    a = make_pool(root, object_reuse=True)
    put(a, range(FULL))
    cur = read_super_of(root, "a")
    nonce = cur.nonce ^ 1
    other = fmt.Super(cur.seq + 1, cur.epoch, nonce, fmt.log_name(cur.epoch, nonce, 0))
    fd = fmt.open_file(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    fmt.write_super(fd, other)
    os.close(fd)
    acked = [a.store([item(i, QUARTER)])[1] for i in range(60, 80)]
    a.close()
    assert acked.count(True) == 0, acked


def test_a_failed_close_of_the_old_log_leaks_no_log(root, monkeypatch, io_plan):
    """switch() records the old log as the previous one before it closes it."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 2)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    pool = make_pool(root)
    io_plan.after("close", LOG, errno.EIO, times=5)
    for i in range(200):
        pool.store([item(i % 3, 4096)])
        pool.delete([item(i % 3, 1)[0]])
    logs = pool_files(root, kind="log.")
    pool.close()
    assert len(logs) <= 2, logs


def _fds_of(name):
    out = 0
    for f in os.listdir("/proc/self/fd"):
        try:
            out += name in os.readlink("/proc/self/fd/" + f)
        except OSError:
            pass
    return out


def test_a_reused_segment_that_empties_is_dropped_for_its_readers(root, io_plan):
    """release() unlinks an emptied segment without a DROP: right when nothing
    was ever published there, but with object_reuse its readers hold it open."""
    pool = make_pool(root, object_reuse=True)
    put(pool, range(FULL))
    seg = pool.lookup(item(0, 1)[0]).seg
    peers = PeerSet(root, "b", 1.0, start=False)
    peers.tick()
    for i in range(FULL):
        dst = bytearray(QUARTER)
        assert peers.read(item(i, 1)[0], dst, 7) is None
    gone = [i for i in range(FULL) if pool.lookup(item(i, 1)[0]).seg == seg]
    pool.delete([item(i, 1)[0] for i in gone])
    io_plan.fail("pwrite", "/" + fmt.seg_name(seg))
    pool.store([item(50, QUARTER)])
    for i in range(51, 57):  # it goes at the latest now
        put(pool, [i])
    assert fmt.seg_name(seg) not in pool_files(root, kind="seg.")
    for _ in range(3):
        peers.tick()
    held = _fds_of(fmt.seg_name(seg))
    peers.close()
    pool.close()
    assert held == 0


def copy_pool(src, dst, journal=None):
    """Copy while other engine threads may work: again until nothing that
    names a file changed meanwhile."""
    while True:
        shutil.rmtree(dst, ignore_errors=True)
        os.makedirs(dst)
        size = os.path.getsize(journal) if journal else 0
        names = sorted(os.listdir(src))
        with open(src + "/super", "rb") as f:
            sup = f.read()
        try:
            for n in sorted(names, key=lambda n: "slsuper".find(n[0])):
                shutil.copyfile(src + "/" + n, dst + "/" + n)
        except FileNotFoundError:
            continue
        with open(src + "/super", "rb") as f:
            same = f.read() == sup and sorted(os.listdir(src)) == names
        if same and (not journal or os.path.getsize(journal) == size):
            return size


@pytest.mark.parametrize("p_lose", [None, 1.0])
@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("reuse", [True, False])
@pytest.mark.parametrize("faults", [False, True])
def test_a_kill_at_any_syscall_keeps_every_indexed_object(
    root, tmp_path, monkeypatch, io_plan, reuse, background, faults, p_lose
):
    """Copies the pool before every file operation of a random workload (what
    a kill -9 there leaves) and starts a pool on each copy: all that the owner
    indexed at that moment is there and whole, and live ranges never overlap.
    ``p_lose``: a power loss there instead, which may tear data, not the log."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 2)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    if background:
        monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    sizes = [4096, 9000, 16384, 30000]

    def size(i):
        return sizes[(i * 7919) % 4]

    kw = dict(object_reuse=reuse, streams=2, capacity_bytes=1 << 20, peer_lag_s=0.0)
    snaps = root + "_snaps"
    os.mkdir(snaps)
    shots = []
    journal = str(tmp_path / "journal")
    lock = threading.Lock()
    pool = None
    rng = random.Random(5)
    p = [1.0]

    def shoot(op, path, off, n):
        if pool is None or "/pools/a" not in path or rng.random() > p[0]:
            return None
        with lock:
            live = {key_index(s): e for _, s, e in pool.live()}
            dst = os.path.join(snaps, str(len(shots)))
            n_journal = copy_pool(
                os.path.join(root, "pools", "a"),
                dst + "/pools/a",
                journal if p_lose else None,
            )
            # A rotation's thread shoots while the workload goes on.
            now = {key_index(s): e for _, s, e in pool.live()}
            live = {i: e for i, e in live.items() if now.get(i) == e}
            shots.append((op, os.path.basename(path), live, dst, n_journal))
        return None

    p[0] = 0.1 if p_lose else 0.25
    if p_lose:
        native.module().testing_set_journal(journal)
    pool = make_pool(root, **kw)
    ops = ("pwrite", "ftruncate", "fdatasync", "fsync", "unlink", "close")
    if faults:
        for k in range(12):
            io_plan.add(("pwrite", "fdatasync"), LOG, "fail", nth=20 + 23 * k)
            io_plan.add("pwrite", SUPER, "fail", nth=5 + 3 * k)
            io_plan.add("pwrite", SEG_FILE, "after", nth=40 + 41 * k)
    io_plan.add(ops, None, "call", 0, times=None).fn = shoot
    n = 0
    for _ in range(160):
        r = rng.random()
        if r < 0.75:
            k = rng.randint(1, 4)
            pool.store([item(i, size(i)) for i in range(n, n + k)])
            n += k
        elif r < 0.85 and keys_of(pool):
            j = rng.choice(sorted(keys_of(pool)))
            pool.delete([item(j, 1)[0]])
        elif keys_of(pool):  # stored again, often into its own old range
            j = rng.choice(sorted(keys_of(pool)))
            pool.delete([item(j, 1)[0]])
            pool.store([item(j, size(j))])
    io_plan.rules.clear()
    pool.close()
    native.module().testing_set_journal(None)
    bad = []
    try:
        for op, name, live, dst, n_journal in shots:
            if p_lose:
                with open(journal, "rb") as f, open(journal + ".cut", "wb") as g:
                    g.write(f.read(n_journal))
                recs = [
                    (r[0], dst + r[1][len(root) :], *r[2:])
                    for r in read_journal(journal + ".cut")
                ]
                power_loss(recs, dst, dst, p_lose, 1)
            for again in range(2):
                q = make_pool(dst, **kw)
                got = {key_index(s): e for _, s, e in q.live()}
                ends = {}
                for _, _, e in sorted(q.live(), key=lambda x: (x[2].seg, x[2].off)):
                    if e.off < ends.get(e.seg, 0):
                        bad.append(("overlap", op, name, again))
                    ends[e.seg] = e.off + e.alloc
                miss = [i for i in live if i not in got]
                torn = [
                    i for i in live if i in got and read_back(q, item(i, size(i)))[0]
                ]
                if miss or (torn and not p_lose):
                    bad.append((op, name, again, miss, torn))
                q.close()
    finally:
        shutil.rmtree(snaps, ignore_errors=True)
    assert len(shots) > 40
    assert not bad, (len(bad), len(shots), bad[:5])


def test_a_segment_dropped_by_logging_hits_is_reported(root, io_plan, monkeypatch):
    """flush_hits() may drop a segment to make room for a new log."""
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    a = make_pool(root, object_reuse=True, peer_lag_s=0.0)
    b = make_pool(root, pool_id="b", object_reuse=True)
    gone = []
    a.on_dropped = lambda keys, sizes: gone.extend(keys)
    peers = PeerSet(root, "a", 1.0, start=False, owner=a)
    put(b, [100])
    put(a, range(FULL))
    peers.tick()
    io_plan.fail("pwrite", LOG, errno.ENOSPC, times=2)
    a.note_hits(peers, [item(100, 1)[0]])
    assert a.status()["dropped_segments"] == 1
    n = len(gone)
    for p in (peers, a, b):
        p.close()
    assert n == 4


SHIM = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <string.h>
#include <sys/uio.h>
#include <unistd.h>
/* The first read of WHAT of at least MIN bytes returns only MIN / 2, as an NFS
   O_DIRECT read does whose later RPC failed. */
static int done;
ssize_t preadv(int fd, const struct iovec *v, int n, off_t off) {
  static ssize_t (*real)(int, const struct iovec *, int, off_t);
  if (!real) real = dlsym(RTLD_NEXT, "preadv");
  char link[64], path[512];
  snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t k = readlink(link, path, sizeof path - 1);
  if (k > 0) path[k] = 0;
  if (!done && k > 0 && strstr(path, WHAT) && n == 1 && v[0].iov_len >= MIN) {
    done = 1;
    struct iovec s = {v[0].iov_base, MIN / 2};
    return real(fd, &s, 1, off);
  }
  return real(fd, v, n, off);
}
"""


@pytest.mark.parametrize("what, least", [("/log.", 16384), ("/super", 8192)])
def test_a_short_read_at_a_start_loses_no_segment(root, tmp_path, what, least):
    """A start takes a short read for the end of the log (or for a super with
    no newer copy), and removes every segment that prefix does not name."""
    pool = make_pool(root, capacity_bytes=64 << 20)
    for i in range(200):
        assert pool.store([item(i, 100_000)])[1]
    pool.close()
    segs = len(pool_files(root, kind="seg."))
    (tmp_path / "shim.c").write_text(SHIM)
    so = str(tmp_path / "shim.so")
    subprocess.run(
        [
            "gcc",
            "-shared",
            "-fPIC",
            '-DWHAT="%s"' % what,
            "-DMIN=%d" % least,
            "-o",
            so,
            str(tmp_path / "shim.c"),
            "-ldl",
        ],
        check=True,
    )
    env = dict(
        os.environ,
        LD_PRELOAD=so,
        PYTHONPATH=os.pathsep.join([HERE] + [p for p in sys.path if p]),
    )
    code = (
        "from manifest_fs_helpers import make_pool\n"
        "p = make_pool(%r, capacity_bytes=64 << 20)\np.close()\n" % root
    )
    subprocess.run([sys.executable, "-c", code], env=env)  # it may refuse to start
    pool = make_pool(root, capacity_bytes=64 << 20)
    live = {key_index(s) for _, s, _ in pool.live()}
    pool.close()
    assert len(live) == 200, (len(live), segs, len(pool_files(root, kind="seg.")))


def test_a_key_stored_again_into_its_own_range_survives(root, io_plan):
    """commit_locked puts the waiting DELs before the batch's PUTs."""
    pool = make_pool(root, object_reuse=True)
    put(pool, range(FULL))
    at = pool.lookup(item(11, 1)[0])
    io_plan.call("point", "evict", lambda *a: time.sleep(0.4))
    # Evicts object 11, then expires: its DEL waits, its range is free.
    assert pool.store([item(50, QUARTER)], time.monotonic() + 0.2) == ([], False)
    assert pool.lookup(item(11, 1)[0]) is None
    put(pool, [11])
    now = pool.lookup(item(11, 1)[0])
    assert (now.seg, now.off) == (at.seg, at.off)
    pool.close()
    pool = make_pool(root, object_reuse=True)
    assert read_back(pool, item(11, QUARTER))[0] is None
    pool.close()


def test_a_range_is_free_only_once_its_del_is_logged(root, io_plan):
    """delete() commits before free_slot()."""
    pool = make_pool(root, object_reuse=True, peer_lag_s=0.0)
    put(pool, range(FULL))
    hold = io_plan.block("point", "commit:del")
    t = threading.Thread(target=lambda: pool.delete([item(5, 1)[0]]))
    t.start()
    assert hold.entered.wait(10)
    put(pool, [5])
    hold.release.set()
    t.join(10)
    pool.close()
    pool = make_pool(root, object_reuse=True)
    assert read_back(pool, item(5, QUARTER))[0] is None
    pool.close()


def test_a_restart_keeps_the_order_of_a_compacted_log(root, io_plan):
    """compacted() lists the coldest first and replay() touches in log order;
    test_recency_survives_a_restart's assertion holds for any order."""
    pool = make_pool(root, object_reuse=True)
    for i in range(FULL):
        put(pool, [i])
    pool.touch([item(0, 1)[0]])
    io_plan.fail("pwrite", LOG)
    pool.delete([item(11, 1)[0]])  # its append fails: a new log, compacted
    pool.close()
    pool = make_pool(root, object_reuse=True)
    put(pool, [50])
    put(pool, [51])
    left = keys_of(pool)
    pool.close()
    assert 0 in left and 1 not in left, sorted(left)


def test_a_background_log_that_missed_a_failed_del_is_not_named(
    root, monkeypatch, io_plan
):
    """finish_background() discards its log while log_error is set: here the
    recovery is rate-limited, so rotate() has not abandoned that log."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 2)
    monkeypatch.setattr(pool_mod, "BACKGROUND_ROTATE_KEYS", 0)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 1.0)
    pool = make_pool(root)
    put(pool, [0], 4096)
    hold = io_plan.block("ftruncate", LOG, when=in_rotation_thread)
    io_plan.fail("pwrite", LOG)
    assert not pool.store([item(1, 4096)])[1]  # recovers: the next try waits
    i = 2
    while not hold.entered.is_set():
        put(pool, [i], 4096)
        i += 1
        time.sleep(0.01)
    io_plan.fail("pwrite", LOG)
    pool.delete([item(0, 1)[0]])  # in no log; the held one lists the key
    assert pool.log_error
    hold.release.set()
    time.sleep(1.2)
    put(pool, [100], 4096)
    pool.close()
    pool = make_pool(root)
    got = keys_of(pool)
    pool.close()
    assert got == {*range(2, i), 100}


def test_a_write_that_outlives_close_keeps_its_fd(root, tmp_path, io_plan):
    """close() leaves the fds of segments being written: else their numbers
    go to other files, and the write lands in one of those."""
    pool = make_pool(root)
    hold = io_plan.block("pwrite", SEG_FILE)
    t = threading.Thread(target=lambda: pool.store([item(0, 1 << 16)]))
    t.start()
    assert hold.entered.wait(10)
    pool.close()
    files = [open(tmp_path / str(i), "w+b") for i in range(20)]
    hold.release.set()
    t.join(10)
    sizes = [os.fstat(f.fileno()).st_size for f in files]
    for f in files:
        f.close()
    assert not any(sizes)
