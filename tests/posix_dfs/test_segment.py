# SPDX-License-Identifier: Apache-2.0
"""The immutable-segment layout: own pool, peers, restart, drops, two owners."""

# Standard
import os
import random
import threading
import time

# Third Party
from posix_dfs_helpers import MiB, item, payload
import pytest

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.format import BLOCK, PoolBusyError
from lmcache_l2_plugins.posix_dfs.peers import register_pool
from lmcache_l2_plugins.posix_dfs.segment import SegmentPeers, SegmentPool, seg_name

SEG = MiB


def _pool(root, clock, pool_id="a", segments=4, **kw):
    kw.setdefault("streams", 1)
    pool = SegmentPool(
        root,
        pool_id,
        capacity_bytes=segments * SEG,
        segment_bytes=SEG,
        clock=clock,
        **kw,
    )
    register_pool(root, pool_id)
    return pool


def _reader(root, clock, pool_id="r"):
    return SegmentPeers(root, pool_id, 1.0, clock=clock, start=False)


def _settle(peers):
    peers.tick()
    deadline = time.monotonic() + 30
    while peers.status()["peers_refreshing"] and time.monotonic() < deadline:
        time.sleep(0.01)
    peers.tick()


def _own(pool, it):
    e = pool.lookup(it[0])
    if e is None:
        return "absent", None
    dst = payload(it[2].nbytes, 0)
    return pool.read(it[0], e, dst, it[3], 0.0), bytes(dst)


def _peer(peers, it):
    dst = payload(it[2].nbytes, 0)
    return peers.read(it[0], dst, it[3]), bytes(dst)


@pytest.mark.parametrize("n", [1, 4095, 4096, 4097, 200_000])
def test_own_roundtrip(root, clock, n):
    pool = _pool(root, clock)
    it = item(1, n)
    stored, ok = pool.store([it])
    assert ok and [i for i, _ in stored] == [0]
    assert _own(pool, it) == (None, bytes(it[2]))
    assert pool.store([it]) == ([], True)  # an indexed key is skipped
    pool.close()


def test_peer_serves_an_entry_once_it_sees_it(root, clock):
    a = _pool(root, clock)
    peers = _reader(root, clock)
    x = item(1, 9000)
    assert _peer(peers, x)[0] == "absent"
    a.store([x])
    _settle(peers)
    assert peers.lookup(x[0]) and _peer(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_deleted_key_is_gone_for_owner_and_readers(root, clock):
    a = _pool(root, clock)
    peers = _reader(root, clock)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x, y])
    _settle(peers)
    gone = a.delete([x[0], item(3, 1)[0]])
    assert [k for k, _, _ in gone] == [x[0]]
    _settle(peers)
    assert a.lookup(x[0]) is None and _peer(peers, x)[0] == "absent"
    assert _peer(peers, y) == (None, bytes(y[2]))
    a.close()
    a = _pool(root, clock)  # the DEL is replayed
    assert a.lookup(x[0]) is None and a.lookup(y[0]) is not None
    peers.close()
    a.close()


def test_restart_replays_and_readers_follow_the_new_log(root, clock):
    a = _pool(root, clock)
    peers = _reader(root, clock)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    _settle(peers)
    epoch = a.epoch
    a.close()
    a = _pool(root, clock)
    assert a.epoch == epoch + 1 and _own(a, x) == (None, bytes(x[2]))
    a.store([y])
    _settle(peers)
    assert _peer(peers, x) == (None, bytes(x[2]))
    assert _peer(peers, y) == (None, bytes(y[2]))
    logs = [n for n in os.listdir(a.dir) if n.startswith("slog.")]
    assert len(logs) == 1 and logs[0].startswith("slog.%d." % a.epoch)
    peers.close()
    a.close()


def test_a_live_owner_refuses_a_second_one(root, clock, monkeypatch):
    a = _pool(root, clock)
    # The lock of another process; in one process fcntl locks never conflict.
    real = __import__("fcntl").lockf

    def busy(fd, op, *args):
        raise OSError(11, "busy")

    monkeypatch.setattr("lmcache_l2_plugins.posix_dfs.segment.fcntl.lockf", busy)
    with pytest.raises(PoolBusyError):
        SegmentPool(root, "a", 4 * SEG, SEG, streams=1, clock=clock)
    monkeypatch.setattr("lmcache_l2_plugins.posix_dfs.segment.fcntl.lockf", real)
    a.close()


def test_oldest_segment_drops_and_hit_objects_are_copied_forward(root, clock):
    dropped = []
    a = _pool(root, clock, segments=3, watermark=0.7)
    a.on_dropped = lambda skeys, sizes: dropped.extend(skeys)
    big = SEG // 4 - 2 * BLOCK  # 4 objects per segment
    first = [item(i, big) for i in range(4)]
    a.store(first)
    assert _own(a, first[1])[0] is None  # a hit: copied forward when its segment drops
    for i in range(4, 12):
        a.store([item(i, big)])
    st = a.status()
    assert st["dropped_segments"] >= 1 and st["copied_forward"] >= 1
    assert _own(a, first[1]) == (None, bytes(first[1][2]))
    assert a.lookup(first[0][0]) is None and first[0][1] in dropped
    assert a.status()["used_bytes"] <= 3 * SEG
    a.close()


def test_a_stale_peer_entry_after_a_drop_misses_or_reads_the_right_bytes(root, clock):
    a = _pool(root, clock, segments=3, watermark=0.7)
    peers = _reader(root, clock)
    big = SEG // 4 - 2 * BLOCK
    first = [item(i, big) for i in range(4)]
    a.store(first)
    _settle(peers)
    assert _peer(peers, first[0]) == (None, bytes(first[0][2]))  # opens the segment
    for i in range(4, 12):
        a.store([item(i, big)])
    assert a.lookup(first[2][0]) is None
    # Not refreshed yet: the cached fd still reads the unlinked file.
    reason, data = _peer(peers, first[2])
    assert reason is not None or data == bytes(first[2][2])
    _settle(peers)
    assert _peer(peers, first[2])[0] == "absent"
    peers.close()
    a.close()


def test_a_header_that_does_not_match_is_a_miss(root, clock):
    a = _pool(root, clock)
    x = item(1, 9000)
    stored, _ = a.store([x])
    e = stored[0][1]
    path = os.path.join(a.dir, seg_name(e.seg))
    with open(path, "r+b") as f:
        f.seek(e.off + 100)
        f.write(b"\x01")
    assert _own(a, x)[0] == "header"
    a.close()


def test_a_payload_the_filesystem_did_not_deliver_is_a_crc_miss(root, clock):
    """Zeros where the data never landed, under a valid header and PUT."""
    a = _pool(root, clock)
    x = item(1, 9000)
    stored, _ = a.store([x])
    e = stored[0][1]
    with open(os.path.join(a.dir, seg_name(e.seg)), "r+b") as f:
        f.seek(e.off + BLOCK + 4096)
        f.write(bytes(4096))
    assert _own(a, x)[0] == "crc"
    a.close()


def test_failed_write_seals_its_segment(root, clock, monkeypatch):
    a = _pool(root, clock)
    a.store([item(1, 9000)])
    first = a.lookup(item(1, 9000)[0]).seg
    real = fmt.pwrite_full
    calls = []

    def fail_once(fd, bufs, off, total):
        if not calls:
            calls.append(off)
            raise OSError(5, "injected")
        return real(fd, bufs, off, total)

    monkeypatch.setattr(fmt, "pwrite_full", fail_once)
    assert a.store([item(2, 9000)]) == ([], False)
    stored, ok = a.store([item(3, 9000)])
    assert ok and stored[0][1].seg != first  # never written into the sealed one
    a.close()


def test_two_owners_of_one_pool_never_mix_bytes(root, clock):
    """Locks that do not reach: each owner writes its own segments; readers
    get the right bytes or misses."""
    a = _pool(root, clock)
    b = _pool(root, clock)  # same process: the lock does not conflict
    peers = _reader(root, clock)
    items = [item(i, 6000 + i) for i in range(40)]
    for i, it in enumerate(items):
        (a if i % 2 else b).store([it])
    _settle(peers)
    got = 0
    for it in items:
        reason, data = _peer(peers, it)
        if reason is None:
            got += 1
            assert data == bytes(it[2])
    assert got > 0
    peers.close()
    a.close()
    b.close()


def test_store_drop_race_never_returns_wrong_bytes(root):
    """Real threads: an owner storing and dropping segments, a reader reading
    every key it ever saw; every accepted read must be byte-exact."""
    a = _pool(root, None, segments=3, watermark=0.7)
    peers = SegmentPeers(root, "r", 0.01, start=True)
    stop = threading.Event()
    wrong, ok = [], [0]
    size = SEG // 8

    def writer():
        i = 0
        while not stop.is_set():
            a.store([item(i, size + i % 7)])
            i += 1

    def reader():
        rng = random.Random(1)
        while not stop.is_set():
            k = rng.randrange(0, 400)
            it = item(k, size + k % 7)
            reason, data = _peer(peers, it)
            if reason is None:
                ok[0] += 1
                if data != bytes(it[2]):
                    wrong.append(k)

    ts = [threading.Thread(target=writer)] + [
        threading.Thread(target=reader) for _ in range(3)
    ]
    for t in ts:
        t.start()
    time.sleep(4)
    stop.set()
    for t in ts:
        t.join(30)
    peers.close()
    a.close()
    assert wrong == [] and ok[0] > 0
    assert a.counts["dropped_segments"] > 0


def test_concurrent_stores_spread_over_the_open_segments(root, clock):
    a = _pool(root, clock, segments=6, streams=3)
    entries = [a.store([item(i, 9000)])[0][0][1] for i in range(6)]
    assert len({e.seg for e in entries}) == 3
    for i in range(6):
        assert _own(a, item(i, 9000)) == (None, bytes(item(i, 9000)[2]))
    a.close()
