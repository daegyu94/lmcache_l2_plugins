# SPDX-License-Identifier: Apache-2.0
"""Read-only peers: registry, tailing, freshness and per-peer indexes (I3, I9)."""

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
    FakeClock,
    crash_child,
    item,
    make_pool,
    payload,
    power_loss,
    power_loss_child,
    read_journal,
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


def _owner(root, clock, pool_id):
    # A lease far above the time steps below: an owner that heartbeats each
    # step stays writable (a lapsed lease is never renewed). G is raised with
    # it, as lease_s / 60 must stay below 0.9 G.
    pool = make_pool(root, clock, pool_id=pool_id, lease_s=4000.0, grace_s=80.0)
    register_pool(root, pool_id)
    return pool


def _reader(root, clock, owner, pool_id="r"):
    # refresh_s bounds how long tick() waits for the peer refresh threads.
    return PeerSet(root, pool_id, 1.0, clock=clock, start=False)


# Generous: a loaded 2-vCPU CI runner can stall a thread for seconds. Hangs
# that tests inject last HANG_S, far longer than any bound they assert.
WAIT_S = 60.0
HANG_S = 120.0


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
    peers = _reader(root, clock, a)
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


def test_peer_reads_validated_bytes_and_sees_deletes(root, clock):
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x, y = item(1, 9000), item(2, 70_000)
    a.store([x, y])
    assert _read(peers, x)[0] == "absent"  # not refreshed yet
    _settle(peers)
    assert peers.lookup(x[0])
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    a.delete([x[0]])
    _settle(peers)
    assert not peers.lookup(x[0])
    assert _read(peers, x)[0] == "absent"
    assert peers.status()["peers"] == 1
    peers.close()
    a.close()


@pytest.mark.parametrize("reuse", [False, True])
@pytest.mark.parametrize("torn", [False, True])
def test_put_visible_before_its_data_is_a_miss_then_a_hit(
    root, clock, monkeypatch, reuse, torn
):
    """I1, I4: data is not synced before its PUT, so a peer can read the PUT
    while the extent still holds zeros or an older object, or (``torn``) only
    the first block with the new header landed (write-behind on the owner's
    client); that read is a miss, never wrong bytes, and once the write lands
    the same entry is a hit."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    if reuse:
        old = item(1, 9000)
        a.store([old, item(3, 5000)])  # the next store goes to old's file
        spot = a.lookup(old[0])
        a.delete([old[0]])
        clock.advance(a.grace_s + 0.01)
        a.heartbeat()  # the old object's extent is free again
    held = []
    real = fmt.pwrite_full

    def write_behind(fd, bufs, off, n):
        if "/data." in os.readlink("/proc/self/fd/%d" % fd):
            held.append((fd, [bytes(b) for b in bufs], off, n))
        else:
            real(fd, bufs, off, n)

    monkeypatch.setattr(fmt, "pwrite_full", write_behind)
    x = item(2, 9000)
    assert a.store([x])[1]
    monkeypatch.setattr(fmt, "pwrite_full", real)
    assert len(held) == 1
    if reuse:
        e = a.lookup(x[0])
        assert (e.file, e.off) == (spot.file, spot.off)
    _settle(peers)
    assert peers.lookup(x[0])
    ((fd, bufs, off, n),) = held
    buf = fmt.aligned_buffer(n)
    buf[:] = b"".join(bufs)
    if torn:  # the header block lands, the rest of the payload does not
        real(fd, [memoryview(buf)[: fmt.BLOCK]], off, fmt.BLOCK)
    reason, got = _read(peers, x)
    assert reason == ("crc" if torn else "generation" if reuse else "header")
    assert got != bytes(x[2])
    real(fd, [buf], off, n)  # the writeback lands
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_put_inside_the_super_recheck_window_during_takeover_is_kept(
    root, clock, monkeypatch
):
    """§7.4 sequential start: owner A publishes inside its no-recheck window
    after B bumped the epoch. B replays only after waiting out A's lease, so
    B and a reader that follows B's super index that PUT, and A, whose lease
    has lapsed by then, is fenced for good."""
    a = _owner(root, clock, "a")
    x1, x2, x3 = item(1, 9000), item(2, 9000), item(3, 9000)
    assert a.store([x1])[1]  # A's super check passes now
    # A second owner of the same pool in this process (a node-local lock).
    monkeypatch.setattr(pool_mod, "_owned", set())
    b = make_pool(
        root, clock, pool_id="a", wait=False, lease_s=a.lease_s, grace_s=a.grace_s
    )
    assert b.recovering and b.lookup(x1[0]) is None
    assert a.store([x2])[1]  # inside A's window: published to A's own log
    clock.advance(b.takeover_wait_s())
    b.heartbeat()
    assert not b.recovering
    with pytest.raises(pool_mod.PoolFencedError):
        a.store([x3])
    assert b.lookup(x1[0]) and b.lookup(x2[0])
    peers = _reader(root, clock, b)
    _settle(peers)
    assert _read(peers, x2) == (None, bytes(x2[2]))
    peers.close()
    b.close()
    a.close()


def test_peer_reads_a_pool_with_a_larger_alignment(root, clock):
    """Extents in PUTs are in 4 KiB units whatever the pool's alignment."""
    a = make_pool(root, clock, pool_id="a", align_bytes=64 << 10)
    register_pool(root, "a")
    peers = _reader(root, clock, a)
    x, y = item(1, 9000), item(2, 130_000)
    a.store([x, y])
    _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()


def _append_raw(root, pool_id, records):
    """Append ``records`` as one block at the end of a pool's current log."""
    pdir = os.path.join(root, "pools", pool_id)
    sfd = os.open(os.path.join(pdir, "super"), os.O_RDONLY)
    sb = fmt.read_super(sfd)
    os.close(sfd)
    epoch = int(sb.log_name.split(".")[1])
    fd = os.open(os.path.join(pdir, sb.log_name), os.O_RDWR)
    try:
        _, nxt, _ = fmt.read_log(fd, epoch, 0, 1 << 20)
        os.pwrite(fd, fmt.pack_blocks(records, epoch, nxt), nxt * fmt.BLOCK)
    finally:
        os.close(fd)


@pytest.mark.parametrize("kind", [0xA7, 0x05])
def test_reader_skips_only_skippable_unknown_records(root, clock, kind):
    """A peer log block with an unknown skippable record (type >= 0x80) is
    applied around it: the DEL after it still removes the key. An unknown
    type below 0x80 fails that peer closed."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x, y])
    _settle(peers)
    gen_x = a.lookup(x[0]).gen
    rec = struct.pack("<BH", kind, 3) + b"new"
    _append_raw(root, "a", [rec, fmt.encode_del(gen_x, x[0])])
    _settle(peers)
    if kind >= fmt.REC_SKIPPABLE:
        assert _read(peers, x)[0] == "absent"
        assert _read(peers, y) == (None, bytes(y[2]))
        assert peers.status()["peers_failed"] == []
    else:
        assert peers.status()["peers_failed"] == ["a"]
    peers.close()
    a.close()


def test_stale_refresh_fails_closed(root, clock):
    """I3: without a refresh within G - delta, peer hits are misses."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)
    clock.advance(0.9 * a.grace_s + 0.001)
    assert not peers.lookup(x[0])
    assert _read(peers, x)[0] == "stale"
    _settle(peers)
    assert _read(peers, x)[0] is None
    peers.close()
    a.close()


def test_read_delayed_past_grace_is_refused(root, clock, monkeypatch):
    """I3: a read whose bytes arrive G - delta after r is refused after the fact."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)

    def slow(point):
        if point == "load.after_read":
            clock.advance(0.9 * a.grace_s + 0.001)

    monkeypatch.setattr(pool_mod, "fault_hook", slow)
    assert _read(peers, x)[0] == "stale"
    peers.close()
    a.close()


def test_refresh_during_read_does_not_refresh_the_snapshot(root, clock, monkeypatch):
    """I3 (R1): r is the snapshot taken before resolving the entry; a refresh
    that applies the DEL while the read runs does not make it fresh."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)
    clock.advance(0.5 * a.grace_s)
    a.delete([x[0]])

    def refresh_mid_read(point):
        if point == "load.after_read":
            clock.advance(0.45 * a.grace_s)
            peers.tick()  # applies the DEL and advances r

    monkeypatch.setattr(pool_mod, "fault_hook", refresh_mid_read)
    assert _read(peers, x)[0] == "stale"
    peers.close()
    a.close()


def test_capped_tail_does_not_advance_r(root, clock, monkeypatch):
    """I3 (R2): a refresh that stops before the log tail keeps the old r."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    a.store([item(0, 100)])
    _settle(peers)
    for i in range(1, 4):
        a.store([item(i, 100)])  # one block per batch
    monkeypatch.setattr(peers_mod, "MAX_TICK_BLOCKS", 1)
    clock.advance(0.9 * a.grace_s + 0.001)
    _settle(peers)
    assert _read(peers, item(1, 100))[0] == "stale"  # applied, but r is old
    monkeypatch.setattr(peers_mod, "MAX_TICK_BLOCKS", 4096)
    _settle(peers)
    assert _read(peers, item(3, 100))[0] is None
    peers.close()
    a.close()


def test_same_key_in_two_pools_and_gen_matched_deletes(root, clock):
    """I9: tables never merge; a DEL removes only its own pool's object."""
    a, c = _owner(root, clock, "a"), _owner(root, clock, "c")
    peers = _reader(root, clock, a)
    k_a = item(1, 9000)
    k_c = (k_a[0], k_a[1], payload(9000, 77), k_a[3])  # same key, other bytes
    a.store([k_a])
    c.store([k_c])
    _settle(peers)
    assert _read(peers, k_a) == (None, bytes(k_a[2]))  # registry order: a first
    a.delete([k_a[0]])
    _settle(peers)
    assert _read(peers, k_c) == (None, bytes(k_c[2]))
    # Delete and re-store in c between two ticks: the DEL names the old gen
    # only, so the new object stays listed.
    c.delete([k_c[0]])
    k_c2 = (k_a[0], k_a[1], payload(9000, 78), k_a[3])
    c.store([k_c2])
    _settle(peers)
    assert _read(peers, k_c2) == (None, bytes(k_c2[2]))
    peers.close()
    a.close()
    c.close()


@pytest.mark.parametrize("event", ["rotate", "restart"])
def test_peer_log_switch_rebuilds_off_the_tick(root, clock, event):
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)
    if event == "rotate":
        a.rotate()
    else:
        a.close()
        a = _owner(root, clock, "a")
    peers.tick()  # the rebuild runs on this peer's refresh thread only

    def rebuilt():
        if peers.status()["peer_entries"] == 1 and _read(peers, x)[0] is None:
            return True
        _settle(peers)
        return False

    _wait_until(rebuilt)
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_reader_skips_its_own_pool(root, clock):
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a, pool_id="a")
    a.store([item(1, 100)])
    _settle(peers)
    assert peers.status()["peers"] == 0
    peers.close()
    a.close()


CHILD = """
import sys
sys.path.insert(0, %(here)r)
import torch
from test_posix_dfs_adapter import Arena, key, make_adapter, store
arena = Arena()
adapter = make_adapter(%(root)r, arena.desc(), pool_id="writer", refresh_ms=50,
                       grace_s=2.0)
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
        reader = make_adapter(
            root, arena.desc(), pool_id="reader", refresh_ms=50, grace_s=2.0
        )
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
        assert load(reader, keys, [arena.obj((2, 16, 64, 8)) for _ in keys]) == [
            False,
            True,
            True,
            True,
        ]
        assert reader.get_usage().total_bytes_used == 0  # peers are not counted
        # The writer heartbeats every 0.33 s; its lock, held by another
        # process, is visible, so the contract checks find nothing.
        time.sleep(1.0)
        status = reader.report_status()
        assert status["contract_violation"] is None and status["peers_failed"] == []
    finally:
        if reader is not None:
            reader.close()
        child.stdin.write("\n")
        child.stdin.close()
        assert child.wait(timeout=30) == 0


# --------------------------------------------------------------------------
# Contract checks: fcntl locks reach other clients, held fds see super writes
# --------------------------------------------------------------------------


def test_unseen_lock_of_a_live_owner_fails_that_peer_closed(root, clock, monkeypatch):
    """A live owner's lock that this client cannot see breaks the contract for
    that pool: it fails closed; the other pools and the own pool go on."""
    a = _owner(root, clock, "a")
    b = _owner(root, clock, "b")
    mine = _owner(root, clock, "r")
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    b.store([y])
    # In one process an owner's own lock never looks held: as a node-local
    # lock would. Pool b's lock is reported as seen.
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    real = peers_mod.lock_visible
    b_super = os.path.realpath(os.path.join(root, "pools", "b", "super"))
    monkeypatch.setattr(
        peers_mod,
        "lock_visible",
        lambda fd: os.path.realpath("/proc/self/fd/%d" % fd) == b_super or real(fd),
    )
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False, on_violation=mine.fence)
    try:
        _settle(peers)
        assert peers.lookup(x[0])  # one look at a free lock is not proof yet
        clock.advance(1.0)
        a.heartbeat()  # the owner is alive in the same epoch after the check
        b.heartbeat()
        _settle(peers)
        assert peers.status()["peers_failed"] == ["a"]
        assert not peers.lookup(x[0]) and peers.lookup(y[0])
        assert peers.status()["contract_violation"] is None and mine.fenced is None
    finally:
        peers.close()
        for p in (mine, b, a):
            p.close()


def test_unseen_lock_of_a_stopped_owner_is_not_a_violation(root, clock, monkeypatch):
    a = _owner(root, clock, "a")
    a.store([item(1, 9000)])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    peers = _reader(root, clock, a)
    _settle(peers)
    a.close()  # clean close: the lock was free because the owner left
    _settle(peers)
    assert peers.status()["peers_failed"] == []
    peers.close()


def _bump_epoch(root, pool_id):
    """Write a higher-epoch super through the owner's fd, as a takeover does."""
    path = os.path.join(root, "pools", pool_id, "super")
    fd = pool_mod.acquire_fd(path)  # the owner's fd: keeps its lock
    try:
        sb = fmt.read_super(fd)
        fmt.write_super(fd, replace(sb, epoch=sb.epoch + 1, seq=sb.seq + 1))
    finally:
        pool_mod.release_fd(path)


def test_unseen_lock_before_a_takeover_is_not_a_violation(root, clock, monkeypatch):
    a = _owner(root, clock, "a")
    a.store([item(1, 9000)])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    peers = _reader(root, clock, a)
    try:
        _settle(peers)
        _bump_epoch(root, "a")  # the next write is a new owner's epoch
        _settle(peers)
        assert peers.status()["peers_failed"] == []
    finally:
        peers.close()
        a.close()


def test_pool_with_an_unseen_lock_is_read_again_after_a_restart(
    root, clock, monkeypatch
):
    a = _owner(root, clock, "a")
    x = item(1, 9000)
    a.store([x])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    peers = _reader(root, clock, a)
    try:
        _settle(peers)
        a.heartbeat()
        _settle(peers)
        assert peers.status()["peers_failed"] == ["a"]
        assert not peers.lookup(x[0])
        a.heartbeat()  # same epoch: still not trusted
        _settle(peers)
        assert not peers.lookup(x[0])
        monkeypatch.setattr(peers_mod, "lock_visible", lambda fd: True)
        _bump_epoch(root, "a")  # restarted, for example after a mount fix
        _settle(peers)
        assert peers.status()["peers_failed"] == [] and peers.lookup(x[0])
    finally:
        peers.close()
        a.close()


def test_held_fd_that_lags_a_fresh_open_is_a_violation(root, clock, monkeypatch):
    a = _owner(root, clock, "a")
    x = item(1, 9000)
    a.store([x])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    monkeypatch.setattr(peers_mod, "lock_visible", lambda fd: True)
    real = peers_mod.read_fresh_super

    def ahead(path):  # a fresh open sees a super write the held fd never does
        sb = real(path)
        return replace(sb, seq=sb.seq + 100)

    monkeypatch.setattr(peers_mod, "read_fresh_super", ahead)
    mine = _owner(root, clock, "r")
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False, on_violation=mine.fence)
    _settle(peers)
    clock.advance(0.05)  # within 0.1 G (G = 80 s): not yet a violation
    _settle(peers)
    assert peers.status()["contract_violation"] is None
    clock.advance(10.0)
    _settle(peers)
    assert "does not see a write" in peers.status()["contract_violation"]
    assert not peers.lookup(x[0])
    assert _read(peers, x)[0] == "contract"
    assert mine.fenced and "filesystem contract" in mine.fenced
    peers.close()
    mine.close()
    a.close()


def test_held_fd_that_catches_up_within_the_bound_is_fine(root, clock, monkeypatch):
    a = _owner(root, clock, "a")
    a.store([item(1, 9000)])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    monkeypatch.setattr(peers_mod, "lock_visible", lambda fd: True)
    real = peers_mod.read_fresh_super
    seen = []

    def fresh_then_write(path):
        sb = real(path)
        seen.append(sb)
        a.heartbeat()  # written after the held-fd read of this refresh
        return real(path)

    monkeypatch.setattr(peers_mod, "read_fresh_super", fresh_then_write)
    peers = _reader(root, clock, a)
    _settle(peers)
    clock.advance(10.0)
    _settle(peers)
    assert seen and peers.status()["contract_violation"] is None
    peers.close()
    a.close()


def test_held_log_fd_that_lags_a_fresh_open_is_a_violation(root, clock, monkeypatch):
    a = _owner(root, clock, "a")
    x = item(1, 9000)
    a.store([x])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    monkeypatch.setattr(peers_mod, "lock_visible", lambda fd: True)
    # A fresh open sees a log block past the tail that the held fd never does.
    monkeypatch.setattr(peers_mod, "fresh_log_has_block", lambda *a: True)
    mine = _owner(root, clock, "r")
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False, on_violation=mine.fence)
    try:
        for _ in range(peers_mod.CONTRACT_CHECK_TICKS // 2 + 1):
            _settle(peers)  # two refreshes each: up to the second check tick
        clock.advance(0.05)  # within 0.1 G (G = 80 s): not yet a violation
        _settle(peers)
        assert peers.status()["contract_violation"] is None
        clock.advance(10.0)
        _settle(peers)
        assert "log of a does not see block" in peers.status()["contract_violation"]
        assert _read(peers, x)[0] == "contract"
        assert mine.fenced and "filesystem contract" in mine.fenced
    finally:
        peers.close()
        mine.close()
        a.close()


def test_held_log_fd_that_catches_up_is_fine(root, clock, monkeypatch):
    a = _owner(root, clock, "a")
    a.store([item(1, 9000)])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    monkeypatch.setattr(peers_mod, "lock_visible", lambda fd: True)
    real = peers_mod.fresh_log_has_block
    seen = []

    def append_then_look(*args):
        a.store([item(100 + len(seen), 9000)])  # after this refresh's super read
        seen.append(real(*args))
        return seen[-1]

    monkeypatch.setattr(peers_mod, "fresh_log_has_block", append_then_look)
    peers = _reader(root, clock, a)
    try:
        for _ in range(peers_mod.CONTRACT_CHECK_TICKS + 1):
            _settle(peers)  # past two check ticks
        clock.advance(10.0)
        _settle(peers)
        assert seen and all(seen)
        assert peers.status()["contract_violation"] is None
    finally:
        peers.close()
        a.close()


# --------------------------------------------------------------------------
# Peer failures stay local to that peer (M4, S1, S4)
# --------------------------------------------------------------------------


def _inode_of_super(root, pool_id):
    return os.stat(os.path.join(root, "pools", pool_id, "super")).st_ino


def test_one_broken_peer_does_not_stall_the_others(root, clock, monkeypatch):
    """M4: an unexpected error refreshing one peer fails that peer only."""
    bad, good = _owner(root, clock, "bad"), _owner(root, clock, "good")
    peers = _reader(root, clock, good)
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
        clock.advance(0.5 * good.grace_s)
        good.heartbeat()
    assert _read(peers, x) == (None, bytes(x[2]))
    assert peers.status()["peers_failed"] == ["bad"]
    monkeypatch.undo()
    peers.close()
    bad.close()
    good.close()


def _refresh_threads():
    return [t for t in threading.enumerate() if t.name.startswith("posix-dfs-refresh-")]


def _open_fds():
    return len(os.listdir("/proc/self/fd"))


def test_blocked_peer_does_not_stall_the_others(root, clock, monkeypatch):
    """A refresh that never returns (a partitioned owner's caps, a hung mount)
    leaves the other peers fresh; the blocked peer fails closed alone, and
    close() neither waits for it nor leaks its thread or fds."""
    blk, good = _owner(root, clock, "blk"), _owner(root, clock, "good")
    x, y = item(1, 9000), item(2, 9000)
    good.store([x])
    blk.store([y])
    fds = _open_fds()
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    blk_ino = _inode_of_super(root, "blk")
    release = threading.Event()
    real = fmt.read_super

    def hang(fd):
        if os.fstat(fd).st_ino == blk_ino:
            release.wait(HANG_S)
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", hang)
    for _ in range(4):
        clock.advance(0.5 * good.grace_s)
        good.heartbeat()
        peers.tick()
        assert _read(peers, x) == (None, bytes(x[2]))
    assert _read(peers, y)[0] == "stale"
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
    known peer stays fresh, ticks keep their period, and close() returns."""
    a, b = _owner(root, clock, "a"), _owner(root, clock, "b")
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    b.store([y])
    peers = _reader(root, clock, a)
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
    for _ in range(4):
        clock.advance(0.5 * a.grace_s)
        a.heartbeat()
        b.heartbeat()
        t0 = time.monotonic()
        peers.tick()
        # One refresh_s (1 s) for the blocked registry read, once; then none.
        # The bound only tells that wait apart from the HANG_S block.
        assert time.monotonic() - t0 < WAIT_S / 4
        assert _read(peers, x) == (None, bytes(x[2]))
        assert _read(peers, y) == (None, bytes(y[2]))
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4
    release.set()
    monkeypatch.undo()
    a.close()
    b.close()


def test_reader_opens_peer_files_read_only(root, clock):
    """A reader holds no write-open fd on files it only reads (registry, a
    peer's super, log and data), so it holds no write caps or tokens that
    another client's metadata call would have to wait for."""
    a = _owner(root, clock, "a")
    x = item(1, 9000)
    a.store([x])
    a.close()  # the owner's own fds would be shared with the reader here
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    assert _read(peers, x)[0] in (None, "stale")  # opens the data file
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
    assert seen >= 3  # registry, super, log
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
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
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

    def hang(point):
        name = threading.current_thread().name
        if point == "peer.resolved" and name.startswith("hang"):
            entered.release()
            release.wait(HANG_S)

    monkeypatch.setattr(pool_mod, "fault_hook", hang)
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


def test_peer_without_a_log_yet_is_skipped(root, clock):
    """M4: a registered pool whose super names no log is not an error."""
    register_pool(root, "empty")
    os.makedirs(os.path.join(root, "pools", "empty"))
    fd = os.open(os.path.join(root, "pools", "empty", "super"), os.O_RDWR | os.O_CREAT)
    fmt.write_super(fd, fmt.Super(4096, 1 << 20, 2, 1, 7, 1, 0, 1000, False, ""))
    os.close(fd)
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x = item(1, 100)
    a.store([x])
    _settle(peers)
    assert peers.status()["peers_failed"] == []
    assert _read(peers, x)[0] is None
    peers.close()
    a.close()


def test_stale_first_peer_falls_through_to_a_fresh_copy(root, clock, monkeypatch):
    """S4: lookup and load agree when the first peer listing a key is stale."""
    a, c = _owner(root, clock, "a"), _owner(root, clock, "c")
    peers = _reader(root, clock, a)
    k_a = item(1, 9000)
    k_c = (k_a[0], k_a[1], payload(9000, 77), k_a[3])
    a.store([k_a])
    c.store([k_c])
    _settle(peers)
    a_ino = _inode_of_super(root, "a")
    real = fmt.read_super
    monkeypatch.setattr(
        fmt, "read_super", lambda fd: None if os.fstat(fd).st_ino == a_ino else real(fd)
    )
    clock.advance(0.9 * a.grace_s + 0.001)
    c.heartbeat()
    peers.tick()  # a's refresh sees a "torn" super and keeps its old r
    assert peers.lookup(k_a[0])
    assert _read(peers, k_c) == (None, bytes(k_c[2]))
    monkeypatch.undo()
    peers.close()
    a.close()
    c.close()


def test_replaced_pool_is_reopened_by_inode_check(root, clock):
    """S1: a pool wiped and recreated under the same id is reopened, not served
    from the old, unlinked files."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    a.close()
    a = _owner(root, clock, "a")  # epoch 2: the recreated pool restarts at 1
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
    """A recreated pool restarts at epoch 1, seq 0: a reopen after ESTALE (an
    NFS client's view of the replaced files) must not compare it with the old
    pool's epoch and seq."""
    a = _owner(root, clock, "a")
    for _ in range(5):
        a.heartbeat()  # the old pool's seq is ahead of a new pool's
    peers = _reader(root, clock, a)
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


def test_fresh_log_has_block_reads_one_block(tmp_path):
    path = str(tmp_path / "log")
    good = fmt.pack_blocks([fmt.encode_del(1, b"k" * 16)], 3, 0)
    bad = fmt.pack_blocks([bytes([5]) + bytes(15)], 3, 1)  # unknown type 5
    with open(path, "wb") as f:
        f.write(good + bad + b"\xff" * fmt.BLOCK)
    assert peers_mod.fresh_log_has_block(path, 3, 0)
    assert not peers_mod.fresh_log_has_block(path, 4, 0)  # another epoch
    assert peers_mod.fresh_log_has_block(path, 3, 1)  # valid but malformed
    assert not peers_mod.fresh_log_has_block(path, 3, 2)  # the end
    assert not peers_mod.fresh_log_has_block(path, 3, 3)  # past the file


def test_log_rotation_clears_a_pending_log_check(root, clock, monkeypatch):
    a = _owner(root, clock, "a")
    a.store([item(1, 9000)])
    monkeypatch.setattr(pool_mod, "owned_in_process", lambda d: False)
    monkeypatch.setattr(peers_mod, "lock_visible", lambda fd: True)
    calls = []

    def ahead_once(*args):  # the held fd never sees it: only a new log ends it
        calls.append(args)
        return len(calls) == 1

    monkeypatch.setattr(peers_mod, "fresh_log_has_block", ahead_once)
    mine = _owner(root, clock, "r")
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False, on_violation=mine.fence)
    try:
        for _ in range(peers_mod.CONTRACT_CHECK_TICKS // 2 + 1):
            _settle(peers)
        assert calls
        a.rotate()
        _settle(peers)
        clock.advance(10.0)
        _settle(peers)
        assert peers.status()["contract_violation"] is None and mine.fenced is None
    finally:
        peers.close()
        mine.close()
        a.close()


def test_a_larger_grace_is_adopted_only_with_a_new_r(root, clock, monkeypatch):
    """§5.3: a G read from a newer super must not stretch the window of an r
    from before it (here the rebuild of the restarted pool's log fails)."""
    a = _owner(root, clock, "a")  # G = 80 s
    x = item(1, 9000)
    a.store([x])
    peers = _reader(root, clock, a)
    _settle(peers)
    assert peers.lookup(x[0])
    a.close()
    a = make_pool(root, clock, pool_id="a", lease_s=4000.0, grace_s=800.0)
    real = fmt.open_file

    def no_new_log(path, flags):
        if os.path.basename(path).startswith("log.") and flags == os.O_RDONLY:
            raise OSError(errno.EIO, "injected")
        return real(path, flags)

    monkeypatch.setattr(fmt, "open_file", no_new_log)
    _settle(peers)
    clock.advance(0.9 * 80 + 1)  # past the old window, inside 0.9 x 800
    assert not peers.lookup(x[0])
    peers.close()
    a.close()


@pytest.mark.parametrize("broken", ["a", "b"])
def test_a_peer_whose_file_cannot_open_falls_back_to_another(
    root, clock, monkeypatch, broken
):
    a, b = _owner(root, clock, "a"), _owner(root, clock, "b")
    x = item(1, 9000)
    a.store([x])
    b.store([x])
    peers = _reader(root, clock, a)
    try:
        _settle(peers)
        real = fmt.open_file
        bad = os.path.join(root, "pools", broken, "data.")

        def fail_one(path, flags):
            if path.startswith(bad):
                raise OSError(errno.EIO, "injected")
            return real(path, flags)

        monkeypatch.setattr(fmt, "open_file", fail_one)
        assert _read(peers, x) == (None, bytes(x[2]))
    finally:
        peers.close()
        a.close()
        b.close()


def test_older_super_copy_does_not_move_a_reader_back(root, clock):
    """A late write of an older super copy over the newest slot (a zombie's
    delayed I/O after a rotation) makes the reader keep r, not rebuild from
    the log that copy names; the peer ages and recovers at the next heartbeat."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    old_log = a.status()["log_name"]
    a.rotate()
    a.store([y])  # only in the new log
    _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    path = os.path.join(root, "pools", "a", "super")
    fd = pool_mod.acquire_fd(path)  # the owner's fd: keeps its lock
    try:
        sb = fmt.read_super(fd)
        fmt.write_super(fd, replace(sb, seq=sb.seq - 2, log_name=old_log))
    finally:
        pool_mod.release_fd(path)
    _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    clock.advance(0.95 * a.grace_s)
    _settle(peers)
    assert _read(peers, y)[0] == "stale"
    a.heartbeat()
    _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()


def test_log_name_going_back_is_not_followed(root, clock):
    """A newer super that names an older log (a repeated or decreasing log
    name) is not rebuilt from: the reader keeps its table, r ages and its hits
    fail closed until a log with a higher name appears."""
    a = _owner(root, clock, "a")
    peers = _reader(root, clock, a)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    old_log = a.status()["log_name"]  # holds x's PUT and no DEL
    a.rotate()
    a.delete([x[0]])
    a.store([y])
    _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    path = os.path.join(root, "pools", "a", "super")
    fd = pool_mod.acquire_fd(path)  # the owner's fd: keeps its lock
    try:
        sb = fmt.read_super(fd)
        fmt.write_super(fd, replace(sb, seq=sb.seq + 1, log_name=old_log))
    finally:
        pool_mod.release_fd(path)
    _settle(peers)
    assert not peers.lookup(x[0])  # the old log was not rebuilt from
    clock.advance(0.95 * a.grace_s)
    _settle(peers)
    assert _read(peers, y)[0] == "stale"  # r did not advance
    a.heartbeat()  # seq past the injected copy
    a.rotate()  # a higher name: followed again
    _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()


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


# --------------------------------------------------------------------------
# Index slots go to live pools (section 8)
# --------------------------------------------------------------------------

DEAD = peers_mod.DEAD_AFTER_S


@pytest.fixture
def small_logs(monkeypatch):
    """Tests below open up to 44 pools; 64-block logs keep that cheap."""
    monkeypatch.setattr(pool_mod, "LOG_BLOCKS", 64)


def _pools(root, clock, ids, start=0):
    """Open and register pools, each holding one key; return {id: (pool, item)}."""
    out = {}
    for i, pid in enumerate(ids, start):
        pool, it = _owner(root, clock, pid), item(i + 1, 100)
        pool.store([it])
        out[pid] = (pool, it)
    return out


def _indexed(peers, pools):
    return {pid for pid, (_, it) in pools.items() if peers.lookup(it[0])}


def _age(peers, clock, live, seconds, steps=8):
    """Advance time in steps; live pools heartbeat and the reader refreshes."""
    for _ in range(steps):
        clock.advance(seconds / steps)
        for pool in live:
            pool.heartbeat()
        _settle(peers)


def _close_all(peers, pools):
    peers.close()
    for pool, _ in pools.values():
        pool.close()


def test_dead_pool_slot_goes_to_a_live_pool_after_the_threshold(
    root, clock, monkeypatch, small_logs
):
    monkeypatch.setattr(peers_mod, "MAX_PEERS", 2)
    pools = _pools(root, clock, ["d0", "d1", "live"])
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    assert _indexed(peers, pools) == {"d0", "d1"}
    assert peers.status()["peers_not_indexed"] == 1
    _age(peers, clock, [pools["live"][0]], 0.9 * DEAD)
    assert _indexed(peers, pools) == {"d0", "d1"}  # not dead yet
    assert peers.status()["peers_not_indexed_live"] == 1
    _age(peers, clock, [pools["live"][0]], 0.3 * DEAD)
    indexed = _indexed(peers, pools)
    assert "live" in indexed and len(indexed) == 2
    st = peers.status()
    assert (st["peers"], st["peers_not_indexed"], st["peers_not_indexed_live"]) == (
        2,
        1,
        0,
    )
    _close_all(peers, pools)


def test_one_late_super_write_is_not_alive(root, clock, monkeypatch, small_logs):
    """A single change (a zombie's late write) does not win a slot."""
    monkeypatch.setattr(peers_mod, "MAX_PEERS", 1)
    pools = _pools(root, clock, ["d", "z"])
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    _age(peers, clock, [], 0.5 * DEAD)
    pools["z"][0].heartbeat()  # one write, then silence
    _age(peers, clock, [], DEAD)
    assert _indexed(peers, pools) == {"d"}
    _close_all(peers, pools)


def test_slow_reader_never_drops_a_live_pool(root, clock, monkeypatch, small_logs):
    """Refreshes far apart (a slow or stopped reader) still see each heartbeat
    as a change, so a live peer keeps its slot against a live candidate."""
    monkeypatch.setattr(peers_mod, "MAX_PEERS", 1)
    pools = _pools(root, clock, ["a", "c"])
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    for _ in range(4):
        # a heartbeats once per 2 x DEAD; c is probed alive in between.
        _age(peers, clock, [p for p, _ in pools.values()], 2 * DEAD, steps=1)
        _age(peers, clock, [pools["c"][0]], 20.0, steps=4)
        assert _indexed(peers, pools) == {"a"}
        assert peers.status()["peers_not_indexed_live"] == 1
    _close_all(peers, pools)


def test_blocked_peer_is_never_dropped(root, clock, monkeypatch, small_logs):
    """A peer whose refresh is blocked (a partitioned owner) keeps its slot."""
    monkeypatch.setattr(peers_mod, "MAX_PEERS", 1)
    pools = _pools(root, clock, ["blk", "c"])
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    blk_ino = _inode_of_super(root, "blk")
    release = threading.Event()
    real = fmt.read_super

    def hang(fd):
        if os.fstat(fd).st_ino == blk_ino:
            assert release.wait(HANG_S)
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", hang)
    for _ in range(8):
        clock.advance(DEAD / 4)
        pools["c"][0].heartbeat()
        peers.tick()
    st = peers.status()
    assert (st["peers_refreshing"], st["peers_not_indexed_live"]) == (1, 1)
    release.set()
    _wait_until(lambda: not peers.status()["peers_refreshing"])
    # The reader, not the owner, was cut off: the next refresh sees a change.
    # (An owner cut off this long has fenced itself and is dead.)
    pools["blk"][0].heartbeat()
    _settle(peers)
    assert _indexed(peers, pools) == {"blk"}
    _close_all(peers, pools)


def _fds_under(path):
    out = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            target = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:
            continue
        if target.startswith(path):
            out.append(target)
    return out


def test_peer_with_a_load_in_flight_is_dropped_only_after_it(
    root, clock, monkeypatch, small_logs
):
    """A dead peer is not dropped under a load; once dropped, its loads miss as
    absent and the reader holds no fd on its files."""
    monkeypatch.setattr(peers_mod, "MAX_PEERS", 1)
    pools = _pools(root, clock, ["a", "c"])
    pools["a"][0].close()  # dead: a closed pool, its files still served
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    it = pools["a"][1]
    entered, release = threading.Event(), threading.Event()
    real = peers_mod.read_object

    def blocked(*args):
        entered.set()
        assert release.wait(HANG_S)
        return real(*args)

    monkeypatch.setattr(peers_mod, "read_object", blocked)
    t = threading.Thread(target=_read, args=(peers, it))
    t.start()
    assert entered.wait(WAIT_S)
    _age(peers, clock, [pools["c"][0]], 1.5 * DEAD)
    assert peers.lookup(it[0])  # still indexed: a load is in flight
    assert peers.status()["peers_not_indexed_live"] == 1
    release.set()
    t.join()
    _age(peers, clock, [pools["c"][0]], 0.1 * DEAD, steps=2)
    assert _indexed(peers, {"a": pools["a"], "c": pools["c"]}) == {"c"}
    assert _read(peers, it)[0] == "absent"
    _wait_until(lambda: not _fds_under(os.path.join(root, "pools", "a") + "/"))
    peers.close()
    pools["c"][0].close()


def test_taken_over_pool_is_indexed_again(root, clock, monkeypatch, small_logs):
    monkeypatch.setattr(peers_mod, "MAX_PEERS", 1)
    pools = _pools(root, clock, ["a", "b"])
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    _age(peers, clock, [pools["b"][0]], 1.2 * DEAD)
    assert _indexed(peers, pools) == {"b"}  # a died, b took its slot
    a, it = pools["a"]
    a.close()
    pools["a"] = (_owner(root, clock, "a"), it)  # takeover: epoch + 1
    _age(peers, clock, [pools["a"][0]], 1.2 * DEAD)
    assert _indexed(peers, pools) == {"a"}  # b died, a is back with its key
    _close_all(peers, pools)


def test_churn_keeps_32_slots_and_live_pools_win(root, clock, small_logs):
    """44 pools over time: at most 32 indexed, a live indexed pool is never
    dropped, live newcomers replace dead pools, and the registry is unchanged
    on disk (a reader without this rule reads it the same way)."""
    g = [f"g{i}" for i in range(32)]
    pools = _pools(root, clock, g)
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
    _settle(peers)
    assert _indexed(peers, pools) == set(g)

    def run(live):
        before = _indexed(peers, pools)
        live_pools = [pools[pid][0] for pid in live]
        for _ in range(150):
            _age(peers, clock, live_pools, 0.01 * DEAD, steps=1)
            st = peers.status()
            assert st["peers"] <= 32
            assert st["peers"] + st["peers_not_indexed"] == len(pools)
            # Live pools indexed before this phase never lose their slot.
            assert live & before <= _indexed(peers, pools)
        indexed = _indexed(peers, pools)
        assert live <= indexed and len(indexed) == 32

    n = [f"n{i}" for i in range(8)]
    pools.update(_pools(root, clock, n, start=32))
    run(set(g[16:]) | set(n))  # g0..g15 die
    m = [f"m{i}" for i in range(4)]
    pools.update(_pools(root, clock, m, start=40))
    run(set(g[16:]) | set(n[4:]) | set(m))  # n0..n3 die

    with open(os.path.join(root, "registry"), "rb") as f:
        assert f.read() == b"".join(encode_registry(pid) for pid in g + n + m)
    _close_all(peers, pools)


# --------------------------------------------------------------------------
# Races with real time (I1, I3)
# --------------------------------------------------------------------------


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


def test_reuse_race_never_returns_wrong_bytes(root):
    """I1, I3: an owner deleting and reusing extents as fast as G allows,
    raced by 10^5 validated peer reads: every accepted read is exact."""
    real = pool_mod.Clock()
    owner = make_pool(
        root,
        real,
        pool_id="a",
        nfiles=1,
        capacity_bytes=1 << 20,
        grace_s=0.1,
        # Near the refusal bound (lease_s / 60 < 0.9 G): a long lease keeps a
        # slow heartbeat on a loaded host from fencing the owner.
        lease_s=5.0,
        heartbeat=True,
    )
    register_pool(root, "a")
    peers = PeerSet(root, "r", 0.003, clock=real, start=True)
    keys = 8
    stop = threading.Event()
    versions = [0] * keys
    reused = 0

    def churn():
        nonlocal reused
        seen = set()
        owner.store([_versioned(k, 0) for k in range(keys)])
        while not stop.is_set():
            for k in range(keys):
                owner.delete([item(k, 1)[0]])
                versions[k] += 1
                stored, _ = owner.store([_versioned(k, versions[k])])
                for _, e in stored:
                    reused += (e.file, e.off) in seen
                    seen.add((e.file, e.off))

    writer = threading.Thread(target=churn)
    writer.start()
    accepted = wrong = 0
    reasons: dict = {}
    rng = random.Random(1)
    try:
        for _ in range(100_000):
            k = rng.randrange(keys)
            dst = payload(6000, 0)
            reason = peers.read(item(k, 1)[0], dst, 7)
            if reason is None:
                accepted += 1
                wrong += not _check(k, bytes(dst))
            else:
                reasons[reason] = reasons.get(reason, 0) + 1
    finally:
        stop.set()
        writer.join()
        peers.close()
        owner.close()
    print("accepted", accepted, "misses", reasons, "reuses", reused)
    assert wrong == 0
    # Progress floor only; the deterministic race test covers validation.
    assert accepted > 0 and reused > 0


class _FrozenBoottime(pool_mod.Clock):
    """Test seam: BOOTTIME never moves, so every refresh stays fresh and the
    freshness check (I3) never refuses a read."""

    def __init__(self) -> None:
        self.t = time.clock_gettime(time.CLOCK_BOOTTIME)

    def boottime(self) -> float:
        return self.t


def _blocks_last_first(real, between):
    """``fmt.pwrite_full`` that writes data-file I/O one 4 KiB block at a
    time, last block first, so an object's header lands after its payload (as
    on a client that buffers and reorders O_DIRECT writes), and calls
    ``between()`` after each block."""

    def write(fd, bufs, offset, total):
        if "/data." not in os.readlink("/proc/self/fd/%d" % fd):
            return real(fd, bufs, offset, total)
        blocks, off = [], offset
        for b in bufs:
            mv = memoryview(b)
            blocks += [(off + s, mv[s : s + 4096]) for s in range(0, len(mv), 4096)]
            off += len(mv)
        for o, mv in reversed(blocks):
            real(fd, [mv], o, len(mv))
            between()

    return write


def test_reuse_race_without_freshness_is_caught_by_header_and_crc(root, monkeypatch):
    """I1 alone: with the freshness check bypassed and G undersized, readers
    hit reused extents through stale entries, also halfway through a write
    whose header lands after its payload; header and CRC checks reject them
    all, and no accepted read is wrong.

    Deterministic: the owner is stepped on a fake clock, and every reader
    pass runs between two block writes of a reusing store.
    """
    keys = 8
    size = [3000 + k * 2500 for k in range(keys)]  # extents shift on reuse
    counts: dict = {}
    wrong = 0
    peers = None

    def probe():
        nonlocal wrong
        if peers is None:
            return
        for k in range(keys):
            dst = payload(size[k], 0)
            reason = peers.read(item(k, 1)[0], dst, 7) or "ok"
            if reason == "ok":
                wrong += not _check(k, bytes(dst))
            counts[reason] = counts.get(reason, 0) + 1

    monkeypatch.setattr(fmt, "pwrite_full", _blocks_last_first(fmt.pwrite_full, probe))
    clock = FakeClock()
    owner = make_pool(
        root,
        clock,
        pool_id="a",
        nfiles=1,
        capacity_bytes=1 << 20,
        grace_s=0.01,
        lease_s=0.5,
    )
    register_pool(root, "a")
    owner.store([_versioned(k, 0, size[k]) for k in range(keys)])
    peers = PeerSet(root, "r", 1.0, clock=_FrozenBoottime(), start=False)
    try:
        for v in range(1, 21):
            _settle(peers)  # fresh entries, made stale by this round's reuse
            for k in range(keys):
                owner.delete([item(k, 1)[0]])
                clock.advance(owner.grace_s)  # the extent leaves quarantine
                owner.heartbeat()
                assert owner.store([_versioned(k, v, size[k])])[1]
            probe()
    finally:
        peers.close()
        owner.close()
    print("by reason", counts)
    assert wrong == 0
    assert counts.get("crc", 0) >= 1, counts
    assert counts.get("header", 0) + counts.get("generation", 0) >= 1, counts
    assert "stale" not in counts  # the freshness check never fired


SIGSTOP_READER = """
import os, sys, time
sys.path.insert(0, %(here)r)
from posix_dfs_helpers import item, payload
from lmcache_l2_plugins.posix_dfs import pool as pool_mod
from lmcache_l2_plugins.posix_dfs.peers import PeerSet
peers = PeerSet(%(root)r, "r", 0.02, start=True)
x = item(1, 3 * 4096)
while peers.read(x[0], payload(x[2].nbytes, 0), 7) is not None:
    time.sleep(0.02)
t = {}
def pause(point):
    if point == "peer.resolved":
        pool_mod.fault_hook = None
        t["resolved"] = time.monotonic()
        print("resolved", flush=True)
        sys.stdin.readline()  # the parent answers at once, then stops us
pool_mod.fault_hook = pause
dst = payload(x[2].nbytes, 0)
reason = peers.read(x[0], dst, 7)
print("result", reason, bytes(dst) == bytes(x[2]),
      time.monotonic() - t["resolved"], flush=True)
peers.close()
"""


def test_sigstopped_reader_fails_closed(root):
    """I3: a reader process stopped between resolve and read for longer than G,
    while the owner deletes and reuses the extent, never accepts the bytes.

    The child resumes as soon as it reads its stdin line; the parent writes
    that line right after SIGSTOP, so the only delay longer than G is the
    stopped window itself (asserted from the child's own clock).
    """
    real = pool_mod.Clock()
    owner = make_pool(
        root,
        real,
        pool_id="a",
        nfiles=1,
        capacity_bytes=1 << 20,
        grace_s=0.3,
        lease_s=6.0,
        heartbeat=True,
    )
    register_pool(root, "a")
    x = item(1, 3 * 4096)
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
        ex = owner.lookup(x[0])
        owner.delete([x[0]])
        time.sleep(owner.grace_s + 0.1)
        y = item(2, 3 * 4096)
        owner.store([y])
        ey = owner.lookup(y[0])
        assert (ey.off, ey.file) == (ex.off, ex.file)  # the extent was reused
        os.kill(child.pid, signal.SIGCONT)
        out = child.stdout.readline().split()
        assert out[0] == "result", out
        assert float(out[3]) > owner.grace_s  # the stop, not the child, waited
        assert out[1] != "None", out
        assert child.wait(timeout=30) == 0
    finally:
        if child.poll() is None:
            os.kill(child.pid, signal.SIGCONT)
            child.kill()
        owner.close()


@pytest.mark.parametrize("p_lose", [0.3, 1.0])
def test_power_loss_under_a_reader_never_returns_wrong_bytes(root, tmp_path, p_lose):
    """I1, I3, I4: a reader applied PUTs and DELs that the owner then loses
    to a power loss. Before the owner restarts, after it recovers and while it
    reuses the space, every peer read that succeeds is byte-exact."""
    register_pool(root, "a")
    journal = str(tmp_path / "journal")
    nops = 80
    acked, deleted = power_loss_child(root, journal, "never", 0, nops)
    clock = FakeClock()
    peers = PeerSet(root, "r", 1.0, clock=clock, start=False)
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

    assert check(nops) == len(acked - deleted)  # nothing lost yet
    power_loss(read_journal(journal), root, root, p_lose, seed=0)
    check(nops)  # the reader still holds entries the owner lost
    owner = make_pool(root, clock, capacity_bytes=4 << 20)
    check(nops)
    _settle(peers)
    check(nops)
    clock.advance(owner.grace_s + 0.1)
    owner.heartbeat()
    for i in range(nops, nops + 40):
        owner.store([item(i, size_of(i))])
        if i % 2:
            owner.delete([item(i - 1, 1)[0]])
        check(i + 1)  # between refreshes: stale entries over reused space
        clock.advance(0.3)
        owner.heartbeat()
        _settle(peers)
    check(nops + 40, expect_hits=True)
    peers.close()
    owner.close()
