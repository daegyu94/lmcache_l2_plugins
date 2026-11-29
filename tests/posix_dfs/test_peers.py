# SPDX-License-Identifier: Apache-2.0
"""Read-only peers: registry, log tailing, per-peer indexes, isolation of
blocked or broken peers, races and crashes under a reader."""

# Standard
from dataclasses import replace
import errno
import fcntl
import os
import random
import shutil
import signal
import struct
import subprocess
import sys
import threading
import time

# Third Party
from posix_dfs_helpers import (
    HERE,
    QUARTER,
    SEG,
    FakeClock,
    crash_child,
    item,
    make_pool,
    payload,
    power_loss,
    power_loss_child,
    read_journal,
    read_super_of,
    seg_path,
    size_of,
)
import pytest

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs import peers as peers_mod
from lmcache_l2_plugins.posix_dfs import pool as pool_mod
from lmcache_l2_plugins.posix_dfs.peers import (
    PeerSet,
    decode_registry,
    encode_registry,
    read_registry,
    register_pool,
)

# Generous: a loaded 2-vCPU CI runner can stall a thread for seconds. Hangs
# that tests inject last HANG_S, far longer than any bound they assert.
WAIT_S = 60.0
HANG_S = 120.0


def _owner(root, clock, pool_id, **kw):
    pool = make_pool(root, clock, pool_id=pool_id, **kw)
    register_pool(root, pool_id)
    return pool


def _reader(root, clock, pool_id="r", **kw):
    # refresh_s bounds how long tick() waits for the peer refresh threads.
    return PeerSet(root, pool_id, 1.0, clock=clock, start=False, **kw)


def _wait_until(cond, timeout: float = WAIT_S) -> None:
    """Poll ``cond`` until it holds; fail after ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, "condition not met in %.0f s" % timeout
        time.sleep(0.01)


def _settle(peers):
    """Tick until no peer refresh is still running (log rebuilds take longer)."""
    peers.tick()
    _wait_until(lambda: not peers.status()["peers_refreshing"])
    peers.tick()


def _read(peers, it):
    dst = payload(it[2].nbytes, 0)
    reason = peers.read(it[0], dst, it[3])
    return reason, bytes(dst)


def _rotate(pool, root, monkeypatch):
    """Make ``pool`` rotate its log (same epoch, a new log name)."""
    old = pool_mod.LOG_MIN_BLOCKS
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    name = read_super_of(root, pool.pool_id).log_name
    for i in range(50):
        pool.store([item(90_000 + i, 100)])
        pool.delete([item(90_000 + i, 1)[0]])
        if read_super_of(root, pool.pool_id).log_name != name:
            break
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", old)
    assert read_super_of(root, pool.pool_id).log_name != name


def _write_super(root, pool_id, sb):
    """Write a super copy through the process-wide fd (keeps the owner's lock)."""
    path = os.path.join(root, "pools", pool_id, "super")
    fd = pool_mod.acquire_fd(path)
    try:
        fmt.write_super(fd, sb)
    finally:
        pool_mod.release_fd(path)


def _inode_of_super(root, pool_id):
    return os.stat(os.path.join(root, "pools", pool_id, "super")).st_ino


def _refresh_threads():
    return [t for t in threading.enumerate() if t.name.startswith("posix-dfs-refresh-")]


def _open_fds():
    return len(os.listdir("/proc/self/fd"))


def _fds_on(name):
    out = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            if name in os.readlink("/proc/self/fd/" + fd):
                out.append(fd)
        except OSError:
            pass
    return out


# --------------------------------------------------------------------------
# Registry
# --------------------------------------------------------------------------


def test_registry_block_roundtrip():
    assert decode_registry(encode_registry("pool-1")) == "pool-1"
    assert decode_registry(bytes(4096)) is None


def test_registry_is_idempotent_and_ordered(root):
    for pid in ("a", "b", "a", "c"):
        register_pool(root, pid)
    fd = os.open(os.path.join(root, "registry"), os.O_RDONLY)
    try:
        assert read_registry(fd, 0) == (["a", "b", "c"], 3)
        assert read_registry(fd, 2) == (["c"], 3)
    finally:
        os.close(fd)


def test_torn_registry_block_is_overwritten(root):
    register_pool(root, "a")
    fd = os.open(os.path.join(root, "registry"), os.O_RDWR)
    torn = bytearray(encode_registry("half"))
    torn[100] ^= 0xFF
    os.pwrite(fd, bytes(torn), 4096)
    os.close(fd)
    register_pool(root, "b")
    fd = os.open(os.path.join(root, "registry"), os.O_RDONLY)
    try:
        assert read_registry(fd, 0) == (["a", "b"], 2)
    finally:
        os.close(fd)


def test_registry_fd_is_held_and_reopened_when_replaced(root, clock, monkeypatch):
    """The reader opens the registry once, not once per tick, and still finds
    pools appended later; a replaced registry is reopened by the inode check."""
    a = _owner(root, clock, "a")
    reg = os.path.realpath(os.path.join(root, "registry"))
    opens = []
    real = fmt.open_file

    def counting(path, flags):
        if os.path.realpath(path) == reg and flags & os.O_ACCMODE == os.O_RDONLY:
            opens.append(path)  # the reader's opens; register_pool writes
        return real(path, flags)

    monkeypatch.setattr(fmt, "open_file", counting)
    peers = _reader(root, clock)
    for _ in range(5):
        peers.tick()
    register_pool(root, "b")  # appended while the reader holds its fd
    for _ in range(5):
        peers.tick()
    assert len(opens) == 1
    assert peers.status()["peers"] == 2
    tmp = os.path.join(root, "registry.new")
    with open(tmp, "wb") as f:
        for pid in ("a", "b", "c"):
            f.write(encode_registry(pid))
    os.replace(tmp, reg)
    for _ in range(peers_mod.INODE_CHECK_TICKS):
        peers.tick()  # the registry read that finds the replaced file logs it
    assert peers.status()["peers"] == 3
    assert len(opens) == 2
    peers.close()
    a.close()


# --------------------------------------------------------------------------
# Tailing and validated reads
# --------------------------------------------------------------------------


def test_peer_reads_validated_bytes_and_sees_deletes(root, clock):
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    x, y = item(1, 9000), item(2, 70_000)
    a.store([x, y])
    assert _read(peers, x)[0] == "absent"  # not refreshed yet
    _settle(peers)
    assert peers.lookup(x[0])
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    assert _read(peers, (x[0], x[1], x[2], 8))[0] == "fmt"
    a.delete([x[0]])
    _settle(peers)
    assert not peers.lookup(x[0])
    assert _read(peers, x)[0] == "absent"
    st = peers.status()
    assert (st["peers"], st["peer_entries"], st["peers_failed"]) == (1, 1, [])
    peers.close()
    a.close()


@pytest.mark.parametrize("torn", [False, True])
def test_put_visible_before_its_data_is_a_miss_then_a_hit(
    root, clock, monkeypatch, torn
):
    """Data is not synced before its PUT, so a peer can read the PUT while
    the range still holds zeros, or (``torn``) only the header block landed
    (write-behind on the owner's client); that read is a miss, never wrong
    bytes, and once the write lands the same entry is a hit."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    held = []
    real = fmt.pwrite_full

    def write_behind(fd, bufs, off, n):
        if "/seg." in os.readlink("/proc/self/fd/%d" % fd):
            held.append((fd, [bytes(b) for b in bufs], off, n))
        else:
            real(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", write_behind)
    x = item(2, 9000)
    assert a.store([x])[1]
    monkeypatch.setattr(fmt, "pwrite_full", real)
    _settle(peers)
    assert peers.lookup(x[0])
    ((fd, bufs, off, n),) = held
    buf = fmt.aligned_buffer(n)
    buf[:] = b"".join(bufs)
    if torn:  # the header block lands, the rest of the payload does not
        real(fd, [memoryview(buf)[: fmt.BLOCK]], off, fmt.BLOCK)
    reason, got = _read(peers, x)
    assert reason == ("crc" if torn else "header") and got != bytes(x[2])
    real(fd, [buf], off, n)  # the writeback lands
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_a_stale_entry_after_a_drop_misses_or_reads_the_right_bytes(root, clock):
    """A reader that has not seen the DROP yet still holds the dropped
    segment's entries; they read that object's bytes or miss. The DROP then
    removes them and closes the reader's fd on the unlinked file."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    first = [item(i, QUARTER) for i in range(4)]
    a.store(first)
    seg1 = fmt.seg_name(a.lookup(first[0][0]).seg)
    _settle(peers)
    assert _read(peers, first[0]) == (None, bytes(first[0][2]))  # opens seg1
    for i in range(4, 9):
        assert a.store([item(i, QUARTER)])[1]
    assert a.lookup(first[2][0]) is None  # seg1 dropped and unlinked
    reason, data = _read(peers, first[2])
    assert reason is not None or data == bytes(first[2][2])
    assert reason in (None, "errno")
    _settle(peers)
    assert _read(peers, first[2])[0] == "absent"
    assert _fds_on(seg1) == []
    assert _read(peers, item(8, QUARTER)) == (None, bytes(item(8, QUARTER)[2]))
    peers.close()
    a.close()


@pytest.mark.parametrize("event", ["rotate", "restart"])
def test_peer_log_switch_rebuilds_off_the_tick(root, clock, monkeypatch, event):
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)
    if event == "rotate":
        _rotate(a, root, monkeypatch)
    else:
        a.close()
        a = _owner(root, clock, "a")
    y = item(2, 9000)
    a.store([y])
    peers.tick()  # the rebuild runs on this peer's refresh thread only

    def rebuilt():
        if peers.status()["peer_entries"] == 2 and _read(peers, y)[0] is None:
            return True
        _settle(peers)
        return False

    _wait_until(rebuilt)
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_reader_skips_its_own_pool(root, clock):
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, pool_id="a")
    a.store([item(1, 100)])
    _settle(peers)
    assert peers.status()["peers"] == 0
    peers.close()
    a.close()


def test_same_key_in_two_pools_tables_never_merge(root, clock):
    """A DEL removes only its own pool's object; a DEL and a new PUT of the
    same key between two refreshes leave the new object listed."""
    a, c = _owner(root, clock, "a"), _owner(root, clock, "c")
    peers = _reader(root, clock)
    k_a = item(1, 9000)
    k_c = (k_a[0], k_a[1], payload(9000, 77), k_a[3])  # same key, other bytes
    a.store([k_a])
    c.store([k_c])
    _settle(peers)
    assert _read(peers, k_a) == (None, bytes(k_a[2]))  # registry order: a first
    a.delete([k_a[0]])
    _settle(peers)
    assert _read(peers, k_c) == (None, bytes(k_c[2]))
    c.delete([k_c[0]])
    k_c2 = (k_a[0], k_a[1], payload(9000, 78), k_a[3])
    c.store([k_c2])
    _settle(peers)
    assert _read(peers, k_c2) == (None, bytes(k_c2[2]))
    peers.close()
    a.close()
    c.close()


def _append_raw(root, pool_id, records):
    """Append ``records`` as one block at the end of a pool's current log."""
    sb = read_super_of(root, pool_id)
    fd = os.open(os.path.join(root, "pools", pool_id, sb.log_name), os.O_RDWR)
    try:
        _, nxt = fmt.read_log(fd, sb, 0)
        os.pwrite(fd, fmt.pack_blocks(records, sb, nxt), nxt * fmt.BLOCK)
    finally:
        os.close(fd)


def test_malformed_log_fails_only_that_peer(root, clock):
    """A valid log block with an unknown record type fails its peer closed:
    its keys miss from then on; the other peers go on."""
    a, b = _owner(root, clock, "a"), _owner(root, clock, "b")
    peers = _reader(root, clock)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    b.store([y])
    _settle(peers)
    _append_raw(root, "a", [b"\x05" + bytes(15)])
    _settle(peers)
    assert peers.status()["peers_failed"] == ["a"]
    assert not peers.lookup(x[0]) and _read(peers, x)[0] == "absent"
    a.store([item(3, 100)])
    _settle(peers)
    assert not peers.lookup(item(3, 1)[0])  # failed until the reader restarts
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()
    b.close()


def test_unknown_format_version_fails_the_peer(root, clock):
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    a.store([item(1, 100)])
    _settle(peers)
    sb = read_super_of(root)
    _write_super(root, "a", replace(sb, seq=sb.seq + 1, version=sb.version + 1))
    _settle(peers)
    assert peers.status()["peers_failed"] == ["a"]
    assert not peers.lookup(item(1, 1)[0])
    peers.close()
    a.close()


def test_peer_without_a_log_yet_is_skipped(root, clock):
    """A registered pool whose super names no log is not an error."""
    register_pool(root, "empty")
    os.makedirs(os.path.join(root, "pools", "empty"))
    fd = os.open(os.path.join(root, "pools", "empty", "super"), os.O_RDWR | os.O_CREAT)
    fmt.write_super(fd, fmt.Super(seq=1, epoch=1, nonce=7, log_name=""))
    os.close(fd)
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    x = item(1, 100)
    a.store([x])
    _settle(peers)
    st = peers.status()
    assert (st["peers"], st["peers_failed"]) == (2, [])
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


@pytest.mark.parametrize("damage", ["older", "torn"])
def test_reader_ignores_a_super_that_moves_back(root, clock, monkeypatch, damage):
    """A late write of an older super copy over the newest slot, or a torn
    newest copy, leaves the older copy (lower seq) as the newest valid one:
    the reader keeps its table instead of rebuilding from the old log, and
    follows the owner again at its next rotation."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    _rotate(a, root, monkeypatch)
    a.store([y])
    _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    sb = read_super_of(root)
    if damage == "older":
        _write_super(root, "a", replace(sb, seq=sb.seq - 2, log_name="log.0"))
    else:
        path = os.path.join(root, "pools", "a", "super")
        with open(path, "r+b") as f:
            f.seek((sb.seq % 2) * fmt.BLOCK + 100)
            f.write(b"\xff" * 16)
    assert read_super_of(root).seq < sb.seq
    _settle(peers)
    assert peers.status()["peers_failed"] == []
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    _rotate(a, root, monkeypatch)
    z = item(3, 9000)
    a.store([z])
    _settle(peers)
    assert _read(peers, z) == (None, bytes(z[2]))
    peers.close()
    a.close()


@pytest.mark.parametrize("broken", ["a-open", "b-open", "a-corrupt"])
def test_a_peer_read_that_fails_falls_back_to_another(root, clock, monkeypatch, broken):
    """A segment that cannot be opened, or a copy that fails validation, in
    one peer is a miss there; the read goes on to the next peer listing it."""
    a, b = _owner(root, clock, "a"), _owner(root, clock, "b")
    x = item(1, 9000)
    a.store([x])
    b.store([x])
    peers = _reader(root, clock)
    try:
        _settle(peers)
        pid, how = broken.split("-")
        if how == "open":
            real = fmt.open_file
            bad = os.path.join(root, "pools", pid, "seg.")

            def fail_one(path, flags):
                if path.startswith(bad):
                    raise OSError(errno.EIO, "injected")
                return real(path, flags)

            monkeypatch.setattr(fmt, "open_file", fail_one)
        else:
            e = a.lookup(x[0])
            with open(seg_path(a, e), "r+b") as f:
                f.seek(e.off + fmt.BLOCK + 10)
                f.write(b"\x99")
        assert _read(peers, x) == (None, bytes(x[2]))
    finally:
        peers.close()
        a.close()
        b.close()


def test_two_owners_of_one_pool_give_readers_right_bytes_or_misses(root, clock):
    """Locks that do not reach (one process here): each owner writes its own
    segments, so a reader of that pool never gets mixed bytes."""
    a = _owner(root, clock, "a")
    b = make_pool(root, clock)  # same process: the lock does not conflict
    peers = _reader(root, clock)
    items = [item(i, 6000 + i) for i in range(40)]
    for i, it in enumerate(items):
        (a if i % 2 else b).store([it])
    _settle(peers)
    got = 0
    for it in items:
        reason, data = _read(peers, it)
        if reason is None:
            got += 1
            assert data == bytes(it[2])
    assert got > 0
    peers.close()
    a.close()
    b.close()


# --------------------------------------------------------------------------
# Peer failures stay local to that peer
# --------------------------------------------------------------------------


def test_one_broken_peer_does_not_stall_the_others(root, clock, monkeypatch):
    """An unexpected error refreshing one peer fails that peer only."""
    bad, good = _owner(root, clock, "bad"), _owner(root, clock, "good")
    peers = _reader(root, clock)
    x = item(1, 9000)
    good.store([x])
    bad_ino = _inode_of_super(root, "bad")
    real = fmt.read_super

    def broken(fd):
        if os.fstat(fd).st_ino == bad_ino:
            raise RuntimeError("malformed peer")
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", broken)
    for _ in range(3):
        _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))
    assert peers.status()["peers_failed"] == ["bad"]
    monkeypatch.undo()
    peers.close()
    bad.close()
    good.close()


def test_blocked_peer_does_not_stall_the_others(root, clock, monkeypatch):
    """A refresh that never returns (a partitioned owner's caps, a hung mount)
    leaves the other peers refreshing; the blocked peer keeps serving its last
    index (its segments are immutable), and close() neither waits for it nor
    leaks its thread or fds."""
    blk, good = _owner(root, clock, "blk"), _owner(root, clock, "good")
    x, y = item(1, 9000), item(2, 9000)
    good.store([x])
    blk.store([y])
    fds = _open_fds()
    peers = _reader(root, clock)
    _settle(peers)
    blk_ino = _inode_of_super(root, "blk")
    release = threading.Event()
    real = fmt.read_super

    def hang(fd):
        if os.fstat(fd).st_ino == blk_ino:
            release.wait(HANG_S)
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", hang)
    for i in range(4):
        z = item(10 + i, 9000)
        good.store([z])
        peers.tick()
        assert _read(peers, z) == (None, bytes(z[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    assert peers.status()["peers_refreshing"] == 1
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4  # not the HANG_S block
    assert len(_refresh_threads()) == 1  # the blocked one, until its syscall returns
    release.set()
    _wait_until(lambda: not _refresh_threads())
    assert _open_fds() == fds
    blk.close()
    good.close()


def test_blocked_registry_stat_does_not_stall_the_peers(root, clock, monkeypatch):
    """A registry fstat or stat that never returns (a partitioned client's
    caps, locks or tokens on the shared registry) delays only discovery: every
    known peer keeps refreshing, ticks keep their period, and close() returns."""
    a, b = _owner(root, clock, "a"), _owner(root, clock, "b")
    a.store([item(1, 9000)])
    b.store([item(2, 9000)])
    peers = _reader(root, clock)
    _settle(peers)
    reg = os.path.realpath(os.path.join(root, "registry"))
    release = threading.Event()
    real_fstat, real_stat = os.fstat, os.stat

    def blocking_fstat(fd, *args, **kw):
        if os.readlink("/proc/self/fd/%d" % fd) == reg:
            release.wait(HANG_S)
        return real_fstat(fd, *args, **kw)

    def blocking_stat(path, *args, **kw):
        if isinstance(path, str) and os.path.realpath(path) == reg:
            release.wait(HANG_S)
        return real_stat(path, *args, **kw)

    monkeypatch.setattr(os, "fstat", blocking_fstat)
    monkeypatch.setattr(os, "stat", blocking_stat)
    for i in range(4):
        xa, xb = item(10 + i, 9000), item(20 + i, 9000)
        a.store([xa])
        b.store([xb])
        t0 = time.monotonic()
        peers.tick()
        # One refresh_s (1 s) for the blocked registry read, once; then none.
        # The bound only tells that wait apart from the HANG_S block.
        assert time.monotonic() - t0 < WAIT_S / 4
        assert _read(peers, xa) == (None, bytes(xa[2]))
        assert _read(peers, xb) == (None, bytes(xb[2]))
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4
    release.set()
    monkeypatch.undo()
    a.close()
    b.close()


def test_reader_opens_peer_files_read_only(root, clock):
    """A reader holds no write-open fd on files it only reads (registry, a
    peer's super, log and segments), so it holds no write caps or tokens that
    another client's metadata call would have to wait for."""
    a = _owner(root, clock, "a")
    x = item(1, 9000)
    a.store([x])
    a.close()  # the owner's own fds would be shared with the reader here
    peers = _reader(root, clock)
    _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))  # opens the segment
    seen = 0
    for name in os.listdir("/proc/self/fd"):
        try:
            target = os.readlink("/proc/self/fd/" + name)
        except OSError:
            continue
        if target.startswith(os.path.realpath(root)):
            seen += 1
            flags = fcntl.fcntl(int(name), fcntl.F_GETFL)
            assert flags & os.O_ACCMODE == os.O_RDONLY, target
    assert seen >= 4  # registry, super, log, segment
    peers.close()


def test_blocked_first_open_does_not_stall_the_others(root, clock, monkeypatch):
    """A first open of one peer's super that hangs (a reader starting while
    that owner is partitioned) blocks only that peer: other pools are still
    discovered and read, and close() returns."""
    blk, good = _owner(root, clock, "blk"), _owner(root, clock, "good")
    x = item(1, 9000)
    good.store([x])
    blk_super = os.path.realpath(os.path.join(root, "pools", "blk", "super"))
    release = threading.Event()
    real = fmt.open_file

    def hang(path, flags):
        if os.path.realpath(path) == blk_super:
            release.wait(HANG_S)
        return real(path, flags)

    monkeypatch.setattr(fmt, "open_file", hang)
    # The owner holds blk's super open; a reader in another process opens its
    # own fd, which the shared table hides here, so drop the owner's entry.
    blk.close()
    fds = _open_fds()
    peers = _reader(root, clock)
    peers.tick()
    late = _owner(root, clock, "late")  # registers while blk's open hangs
    y = item(2, 9000)
    late.store([y])
    peers.tick()
    peers.tick()
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    assert peers.status()["peers_refreshing"] == 1
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4  # not the HANG_S block
    release.set()
    _wait_until(lambda: not _refresh_threads())
    late.close()
    assert _open_fds() == fds
    good.close()


def test_blocked_peer_reads_are_capped(root, clock, monkeypatch):
    """Loads stuck (in flight longer than refresh_s) on one peer's files take
    at most max_reads // 2 I/O threads, and at most max_reads - 1 over all
    peers; past that loads miss as busy at once instead of queueing behind the
    stuck ones. Reads that are merely concurrent are not capped."""
    blk, good = _owner(root, clock, "blk"), _owner(root, clock, "good")
    x, y = item(1, 9000), item(2, 9000)
    good.store([x])
    blk.store([y])
    peers = PeerSet(root, "r", 0.05, clock=clock, start=False, max_reads=4)
    _settle(peers)
    release = threading.Event()
    entered = threading.Semaphore(0)
    real = peers_mod.read_object

    def hang(*args):
        if threading.current_thread().name.startswith("hang"):
            entered.release()
            release.wait(HANG_S)
        return real(*args)

    monkeypatch.setattr(peers_mod, "read_object", hang)
    results = []

    def reader(it):
        results.append(_read(peers, it))

    hung = [
        threading.Thread(target=reader, args=(it,), name="hang-%d" % i)
        for i, it in enumerate([y, y])
    ]
    for t in hung:
        t.start()
        assert entered.acquire(timeout=WAIT_S)
    assert _read(peers, y) == (None, bytes(y[2]))  # 2 in flight, none stuck yet
    clock.advance(0.06)  # > refresh_s: the two hung reads are now stuck
    assert _read(peers, y)[0] == "busy"  # per-peer cap: 4 // 2
    assert _read(peers, x) == (None, bytes(x[2]))  # another peer still reads
    hung.append(threading.Thread(target=reader, args=(x,), name="hang-2"))
    hung[-1].start()
    assert entered.acquire(timeout=WAIT_S)
    clock.advance(0.06)
    assert _read(peers, x)[0] == "busy"  # global cap: 4 - 1
    release.set()
    for t in hung:
        t.join()
    assert sorted(results) == sorted([(None, bytes(y[2]))] * 2 + [(None, bytes(x[2]))])
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    blk.close()
    good.close()


def test_replaced_pool_is_reopened_by_inode_check(root, clock):
    """A pool wiped and recreated under the same id is reopened, not served
    from the old, unlinked files."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    a.close()
    a = _owner(root, clock, "a")  # epoch 2; the recreated pool restarts at 1
    for _ in range(50):
        _settle(peers)
        if _read(peers, x)[0] is None:
            break
    assert _read(peers, x)[0] is None
    a.close()
    shutil.rmtree(os.path.join(root, "pools", "a"))
    crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(2, 9000)])
        pool.close()
        """,
    )
    for _ in range(peers_mod.INODE_CHECK_TICKS + 2):
        _settle(peers)
        if _read(peers, y)[0] is None:
            break
    assert _read(peers, y) == (None, bytes(y[2]))
    assert _read(peers, x)[0] == "absent"
    peers.close()


def test_recreated_pool_is_read_after_an_estale_reopen(root, clock, monkeypatch):
    """A recreated pool restarts at epoch 1, seq 1: a reopen after ESTALE (an
    NFS client's view of the replaced files) must not compare it with the old
    pool's epoch and seq."""
    a = _owner(root, clock, "a")
    for _ in range(4):
        a.close()
        a = _owner(root, clock, "a")  # the old pool's epoch and seq are ahead
    peers = _reader(root, clock)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    _settle(peers)
    assert _read(peers, x)[0] is None
    a.close()
    shutil.rmtree(os.path.join(root, "pools", "a"))
    crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(2, 9000)])
        pool.close()
        """,
    )
    real, raised = fmt.read_super, []

    def estale_once(fd):
        if not raised:
            raised.append(fd)
            raise OSError(errno.ESTALE, "stale file handle")
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", estale_once)
    for _ in range(5):  # far fewer than INODE_CHECK_TICKS
        _settle(peers)
    assert raised and _read(peers, y) == (None, bytes(y[2]))
    peers.close()


def test_the_first_32_registered_pools_are_indexed_and_the_rest_counted(
    root, clock, monkeypatch
):
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 64)  # 34 pools stay cheap
    ids = [f"p{i:02d}" for i in range(peers_mod.MAX_PEERS + 2)]
    pools = {}
    for i, pid in enumerate(ids):
        pool, it = _owner(root, clock, pid), item(i + 1, 100)
        pool.store([it])
        pools[pid] = (pool, it)
    peers = _reader(root, clock)
    try:
        _settle(peers)
        indexed = {pid for pid, (_, it) in pools.items() if peers.lookup(it[0])}
        assert indexed == set(ids[: peers_mod.MAX_PEERS])
        st = peers.status()
        assert (st["peers"], st["peers_not_indexed"]) == (peers_mod.MAX_PEERS, 2)
        pools[ids[0]][0].close()  # a stopped pool keeps its slot
        _settle(peers)
        assert peers.lookup(pools[ids[0]][1][0])
        assert not peers.lookup(pools[ids[-1]][1][0])
    finally:
        peers.close()
        for pid, (pool, _) in pools.items():
            if pid != ids[0]:
                pool.close()


# --------------------------------------------------------------------------
# Two processes, races with real time, crashes under a reader
# --------------------------------------------------------------------------


CHILD = """
import sys
sys.path.insert(0, %(here)r)
import torch
from test_posix_dfs_adapter import Arena, key, make_adapter, store
arena = Arena()
adapter = make_adapter(%(root)r, arena.desc(), pool_id="writer", refresh_ms=50)
keys = [key(i) for i in range(4)]
objs = [arena.obj((2, 16, 64, 8), fill=i + 0.25) for i in range(4)]
assert store(adapter, keys, objs)
print("stored", flush=True)
sys.stdin.readline()
adapter.delete([keys[0]])
print("deleted", flush=True)
sys.stdin.readline()
adapter.close()
"""


def test_two_processes_two_pools_cross_read(root):
    """A second server process reads the first one's pool, then sees a delete."""
    # Third Party
    from test_posix_dfs_adapter import Arena, key, load, lookup, make_adapter
    import torch

    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    child = subprocess.Popen(
        [sys.executable, "-c", CHILD % {"here": HERE, "root": root}],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    )
    reader = None
    try:
        assert child.stdout.readline().strip() == "stored"
        arena = Arena()
        reader = make_adapter(root, arena.desc(), pool_id="reader", refresh_ms=50)
        keys = [key(i) for i in range(4)]
        _wait_until(lambda: lookup(reader, keys) == [True] * 4)
        dst = [arena.obj((2, 16, 64, 8)) for _ in keys]
        assert load(reader, keys, dst) == [True] * 4
        for i, d in enumerate(dst):
            assert torch.all(d.tensor == i + 0.25)
        assert reader.report_status()["peers"] == 1
        child.stdin.write("\n")
        child.stdin.flush()
        assert child.stdout.readline().strip() == "deleted"
        _wait_until(lambda: lookup(reader, keys[:1]) == [False])
        got = load(reader, keys, [arena.obj((2, 16, 64, 8)) for _ in keys])
        assert got == [False, True, True, True]
        assert reader.get_usage().total_bytes_used == 0  # peers are not counted
        assert reader.report_status()["peers_failed"] == []
    finally:
        if reader is not None:
            reader.close()
        child.stdin.write("\n")
        child.stdin.close()
        assert child.wait(timeout=30) == 0


def _versioned(k: int, v: int, n: int = 6000) -> tuple:
    """Item for key ``k`` whose bytes encode (k, v), so any mix-up is visible."""
    it = item(k, n)
    data = struct.pack("<QQ", k, v) + random.Random(k * 1_000_003 + v).randbytes(n - 16)
    buf = payload(n, 0)
    buf[:] = data
    return it[0], it[1], buf, it[3]


def _check(k: int, data: bytes) -> bool:
    kk, v = struct.unpack_from("<QQ", data)
    return kk == k and data == bytes(_versioned(k, v, len(data))[2])


def test_churn_race_never_returns_wrong_bytes(root):
    """Real threads: an owner re-storing every key under new versions as fast
    as it can, dropping segments all the time, raced by readers on a fast
    refresh; every accepted read is exact."""
    owner = _owner(root, pool_mod.Clock(), "a")
    peers = PeerSet(root, "r", 0.003, start=True)
    keys, size = 8, SEG // 16
    stop = threading.Event()
    counts = {"ok": 0, "wrong": 0}
    reasons: dict = {}

    def churn():
        v = 0
        owner.store([_versioned(k, 0, size) for k in range(keys)])
        while not stop.is_set():
            v += 1
            for k in range(keys):
                owner.delete([item(k, 1)[0]])
                owner.store([_versioned(k, v, size)])

    def reader(seed):
        rng = random.Random(seed)
        while not stop.is_set():
            k = rng.randrange(keys)
            dst = payload(size, 0)
            reason = peers.read(item(k, 1)[0], dst, 7)
            if reason is None:
                counts["ok"] += 1
                counts["wrong"] += not _check(k, bytes(dst))
            else:
                reasons[reason] = reasons.get(reason, 0) + 1

    ts = [threading.Thread(target=churn)] + [
        threading.Thread(target=reader, args=(s,)) for s in range(3)
    ]
    for t in ts:
        t.start()
    time.sleep(3)
    stop.set()
    for t in ts:
        t.join(30)
    peers.close()
    owner.close()
    print("reads", counts, "misses", reasons)
    assert counts["wrong"] == 0 and counts["ok"] > 0
    assert owner.status()["dropped_segments"] > 0


SIGSTOP_READER = """
import os, sys, time
sys.path.insert(0, %(here)r)
from posix_dfs_helpers import QUARTER, item, payload
from lmcache_l2_plugins.posix_dfs import peers as peers_mod
from lmcache_l2_plugins.posix_dfs.peers import PeerSet
peers = PeerSet(%(root)r, "r", 0.02, start=True)
x = item(1, QUARTER)
while peers.read(x[0], payload(x[2].nbytes, 0), 7) is not None:
    time.sleep(0.02)
real = peers_mod.read_object
def pause(*args):
    peers_mod.read_object = real
    print("resolved", flush=True)
    sys.stdin.readline()  # the parent answers at once, then stops us
    return real(*args)
peers_mod.read_object = pause
dst = payload(x[2].nbytes, 0)
reason = peers.read(x[0], dst, 7)
print("result", reason, bytes(dst) == bytes(x[2]), flush=True)
peers.close()
"""


def test_sigstopped_reader_misses_or_reads_the_right_bytes(root):
    """A reader process stopped right before its read while the owner drops
    the object's segment and fills new ones never accepts other bytes."""
    owner = _owner(root, pool_mod.Clock(), "a")
    x = item(1, QUARTER)
    owner.store([x])
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    code = SIGSTOP_READER % {"here": HERE, "root": root}
    child = subprocess.Popen(
        [sys.executable, "-c", code],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        assert child.stdout.readline().strip() == "resolved"
        os.kill(child.pid, signal.SIGSTOP)
        child.stdin.write("\n")
        child.stdin.flush()
        for i in range(2, 14):
            owner.store([item(i, QUARTER)])
        assert owner.lookup(x[0]) is None  # its segment was dropped
        os.kill(child.pid, signal.SIGCONT)
        out = child.stdout.readline().split()
        assert out[0] == "result", out
        assert out[1] != "None" or out[2] == "True", out
        assert child.wait(timeout=30) == 0
    finally:
        if child.poll() is None:
            os.kill(child.pid, signal.SIGCONT)
            child.kill()
        owner.close()


@pytest.mark.parametrize("p_lose", [0.3, 1.0])
def test_power_loss_under_a_reader_never_returns_wrong_bytes(root, tmp_path, p_lose):
    """A reader applied PUTs, DELs and DROPs that the owner then loses to a
    power loss. Before the owner restarts, after it recovers and while it
    stores and drops more, every peer read that succeeds is byte-exact."""
    register_pool(root, "a")
    journal = str(tmp_path / "journal")
    nops = 80
    _, live = power_loss_child(root, journal, "never", 0, nops)
    clock = FakeClock()
    peers = _reader(root, clock)
    _settle(peers)

    def check(upto, expect_hits=False):
        ok = 0
        for i in range(upto):
            it = item(i, size_of(i))
            reason, got = _read(peers, it)
            if reason is None:
                assert got == bytes(it[2]), (p_lose, i)
                ok += 1
        assert ok or not expect_hits
        return ok

    assert check(nops) == len(live)  # nothing lost yet
    power_loss(read_journal(journal), root, root, p_lose, seed=0)
    check(nops)  # the reader still holds entries the owner lost
    owner = make_pool(root, clock)
    check(nops)
    _settle(peers)
    check(nops)
    for i in range(nops, nops + 40):
        owner.store([item(i, size_of(i))])
        if i % 2:
            owner.delete([item(i - 1, 1)[0]])
        check(i + 1)  # between refreshes: entries of dropped segments
        _settle(peers)
    assert owner.status()["dropped_segments"] > 0
    check(nops + 40, expect_hits=True)
    peers.close()
    owner.close()
