# SPDX-License-Identifier: Apache-2.0
"""``object_reuse``: a full pool overwrites its least recently used objects in
place. Readers hold nothing, so every case checks the one rule: a read returns
the object's bytes or a miss."""

# Standard
import errno
import os
import random
import threading
import time

# Third Party
from engines import pool_mod
import diskfmt as fmt
from manifest_fs_helpers import (
    MiB,
    QUARTER,
    SEG,
    crash_child,
    item,
    key_index,
    make_pool,
    pool_files,
    power_loss,
    power_loss_child,
    read_back,
    read_journal,
    read_super_of,
    size_of,
)
from native_seams import LOG, SUPER
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.native import PeerSet

FULL = 12  # objects of QUARTER bytes that fill make_pool's three segments


def keys_of(pool) -> set:
    return {key_index(s) for _, s, _ in pool.live()}


def put(pool, ids, n=QUARTER) -> None:
    assert pool.store([item(i, n) for i in ids])[1]


def check_all(pool, size=lambda i: QUARTER) -> None:
    """Every indexed object reads back whole; live extents never overlap."""
    ends = {}
    for _, _, e in sorted(pool.live(), key=lambda x: (x[2].seg, x[2].off)):
        assert e.off >= ends.get(e.seg, 0)
        ends[e.seg] = e.off + e.alloc
    for i in keys_of(pool):
        it = item(i, size(i))
        assert read_back(pool, it) == (None, bytes(it[2]))


def test_a_full_pool_replaces_its_coldest_objects_in_place(root):
    pool = make_pool(root, object_reuse=True)
    for i in range(FULL):
        put(pool, [i])
    files = pool_files(root, kind="seg.")
    pool.touch([item(0, 1)[0]])
    for i in range(FULL, FULL + 6):
        put(pool, [i])
    live = keys_of(pool)
    assert 0 in live and not live & {1, 2, 3, 4, 5, 6}
    # One more is retired ahead of the next store, and nothing else is lost.
    assert live == {0, *range(8, FULL + 6)}
    assert pool_files(root, kind="seg.") == files
    st = pool.status()
    assert st["dropped_segments"] == 0 and st["reused_slots"] == 6
    check_all(pool)
    pool.close()


def test_a_batch_loses_its_last_keys_first(root):
    """A batch is a prefix in order: its tail is worth nothing without its head."""
    pool = make_pool(root, object_reuse=True)
    put(pool, range(FULL))
    put(pool, [100])
    assert keys_of(pool) == {*range(FULL - 2), 100}
    pool.touch([item(i, 1)[0] for i in range(FULL - 2)])
    put(pool, [101, 102])
    # 100 is the coldest now; then 9 and 8 are retired ahead.
    assert keys_of(pool) == {*range(8), 101, 102}
    pool.close()


@pytest.mark.parametrize("reuse", [True, False])
def test_a_restart_finds_exactly_the_live_objects(root, reuse):
    """The log names every reuse, so an engine without it reads it too."""
    pool = make_pool(root, object_reuse=True)
    rng = random.Random(3)
    for i in range(80):
        put(pool, [i])
        pool.touch([item(rng.choice(sorted(keys_of(pool))), 1)[0]])
    live = keys_of(pool)
    pool.close()
    pool = make_pool(root, object_reuse=reuse)
    assert keys_of(pool) == live
    check_all(pool)
    if reuse:  # the free ranges are found again: no segment has to drop
        for i in range(80, 100):
            put(pool, [i])
        assert pool.status()["dropped_segments"] == 0
        check_all(pool)
    pool.close()


def test_recency_survives_a_restart(root):
    pool = make_pool(root, object_reuse=True)
    for i in range(FULL):
        put(pool, [i])
    pool.touch([item(0, 1)[0]])
    pool.close()
    make_pool(root, object_reuse=True).close()  # writes the log in that order
    pool = make_pool(root, object_reuse=True)
    put(pool, [50])
    assert 0 not in keys_of(pool) or 1 not in keys_of(pool)
    pool.close()


def test_a_reader_of_a_replaced_object_misses(root):
    pool = make_pool(root, object_reuse=True)
    old = item(0, QUARTER)
    put(pool, [0])
    e = pool.lookup(old[0])
    for i in range(1, FULL + 2):
        put(pool, [i])
    assert any(x.seg == e.seg and x.off == e.off for _, _, x in pool.live())
    dst = bytearray(QUARTER)
    assert pool.read(old[0], e, dst, old[3]) == "crc"
    pool.close()


def test_a_peer_learns_of_a_reuse_before_the_overwrite(root):
    """Slots are retired one batch ahead, in the log append that a store makes
    anyway: a peer that followed the last store never picks a slot that the
    next one overwrites."""
    pool = make_pool(root, object_reuse=True)
    for i in range(FULL + 1):
        put(pool, [i])
    peers = PeerSet(root, "b", 0.05, start=False)
    for i in range(FULL + 1, FULL + 30):
        peers.tick()
        listed = [k for k in range(i) if peers.lookup(item(k, 1)[0])]
        assert len(listed) == FULL - 1
        put(pool, [i])  # the peer has not seen this one
        for k in listed:
            _, _, src, fp = it = item(k, QUARTER)
            dst = bytearray(QUARTER)
            assert peers.read(it[0], dst, fp) is None and dst == src
    peers.close()
    pool.close()


def test_deleted_space_is_reused_at_once(root):
    pool = make_pool(root, object_reuse=True)
    put(pool, range(FULL))
    pool.delete([item(i, 1)[0] for i in (3, 7)])
    put(pool, [20, 21])
    assert {0, 1, 2, 4, 5, 6, 20, 21} <= keys_of(pool)
    assert pool.status()["dropped_segments"] == 0
    check_all(pool)
    pool.close()


def test_a_crash_after_an_overwrite_loses_only_that_slot(root):
    """The bytes are replaced before any record says so."""
    out = crash_child(
        root,
        """
        pool = make_pool(root, object_reuse=True)
        for i in range(12):
            assert pool.store([item(i, QUARTER)])[1]
        def die(point):
            if point == "store.after_data":
                os._exit(9)
        pool_mod.fault_hook = die
        print("ready", flush=True)
        pool.store([item(50, QUARTER)])
        """,
    )
    assert "ready" in out
    pool = make_pool(root, object_reuse=True)
    assert keys_of(pool) == set(range(FULL))
    got = {i: read_back(pool, item(i, QUARTER))[0] for i in range(FULL)}
    assert got.pop(0) == "crc" and set(got.values()) == {None}
    pool.close()


def test_a_later_start_stops_an_owner_that_reuses(root):
    """An owner whose lock did not hold sees the later start at its next
    reuse: it cannot keep overwriting objects of the new owner."""
    a = make_pool(root, object_reuse=True)
    put(a, range(FULL))
    native._owned.clear()  # fcntl locks do not conflict within one process
    b = make_pool(root, object_reuse=True)
    assert not a.store([item(60, QUARTER)])[1]
    assert not a.store([item(61, QUARTER)])[1]
    bad = [i for i in range(FULL) if read_back(b, item(i, QUARTER))[0] is not None]
    assert len(bad) <= 1
    b.close()
    a.close()


@pytest.mark.parametrize("lag", [0.0, 0.1])
@pytest.mark.parametrize("seed", range(4))
def test_mixed_sizes_never_overlap_or_exceed_the_capacity(root, seed, lag):
    rng = random.Random(seed)
    sizes = [4096, 64 << 10, 200_000, QUARTER, 700_001]

    def size(i):
        return sizes[hash((seed, i)) % len(sizes)]

    kw = dict(object_reuse=True, streams=2, capacity_bytes=16 * MiB, peer_lag_s=lag)
    pool = make_pool(root, **kw)
    n = reused = 0
    for _ in range(400):
        op = rng.random()
        live = sorted(keys_of(pool)) if op > 0.7 else []
        if op <= 0.7:
            ids = range(n, n + rng.randint(1, 6))
            n = ids.stop
            assert pool.store([item(i, size(i)) for i in ids])[1]
        elif op < 0.85 and live:
            pool.touch([item(i, 1)[0] for i in rng.sample(live, min(5, len(live)))])
        elif op < 0.98 and live:
            pool.delete([item(rng.choice(live), 1)[0]])
        else:
            before = keys_of(pool)
            reused += pool.status()["reused_slots"]
            pool.close()
            pool = make_pool(root, **kw)
            assert keys_of(pool) == before
        assert pool.status()["used_bytes"] <= pool.capacity_bytes
    assert reused + pool.status()["reused_slots"] > 0
    check_all(pool, size)
    files = [os.path.join(pool.dir, f) for f in pool_files(root, kind="seg.")]
    assert sum(map(os.path.getsize, files)) <= pool.capacity_bytes
    pool.close()


def test_a_smaller_capacity_shrinks_the_pool(root):
    pool = make_pool(root, object_reuse=True, capacity_bytes=6 * SEG)
    put(pool, range(20))
    pool.close()
    pool = make_pool(root, object_reuse=True)
    for i in range(30, 40):
        put(pool, [i])
    assert pool.status()["used_bytes"] <= pool.capacity_bytes
    check_all(pool)
    pool.close()


def test_the_rest_of_a_full_segment_is_reused(root):
    """Three objects of 600 kB leave room for one of 200 kB in each segment."""
    pool = make_pool(root, object_reuse=True)
    put(pool, range(9), 600 << 10)
    put(pool, [20, 21], 200 << 10)
    assert keys_of(pool) == {*range(9), 20, 21}
    assert pool.status()["dropped_segments"] == 0
    pool.close()


def test_a_segment_whose_file_is_gone_is_not_reused(root):
    pool = make_pool(root, object_reuse=True)
    put(pool, range(8))
    gone = pool.lookup(item(0, 1)[0])
    pool.delete([item(1, 1)[0]])  # a hole next to it
    pool.close()
    pool = make_pool(root, object_reuse=True)
    (path,) = [
        os.path.join(pool.dir, f)
        for f in pool_files(root, kind="seg.")
        if f == fmt.seg_name(gone.seg)
    ]
    os.unlink(path)
    assert read_back(pool, item(0, QUARTER))[0] == "absent"
    pool.discard(item(0, 1)[0], gone)
    for i in range(20, 24):
        put(pool, [i])
    pool.close()


@pytest.mark.parametrize("lag", [0.0, 0.1])
def test_churn_race_never_returns_wrong_bytes(root, lag):
    """Two threads replace objects in place under own and peer reads."""
    pool = make_pool(root, object_reuse=True, streams=2, peer_lag_s=lag)
    peers = PeerSet(root, "r", 0.003)
    n, stop, counts = [0], threading.Event(), {"ok": 0, "miss": 0, "wrong": 0}
    lock = threading.Lock()

    def writer():
        while not stop.is_set():
            with lock:
                i = n[0]
                n[0] += 2
            pool.store([item(i, QUARTER // 2), item(i + 1, QUARTER // 2)])

    def reader(seed, own):
        rng = random.Random(seed)
        while not stop.is_set():
            it = item(max(0, n[0] - rng.randrange(1, 30)), QUARTER // 2)
            if own:
                reason, got = read_back(pool, it)
            else:
                got = bytearray(QUARTER // 2)
                reason = peers.read(it[0], got, 7)
            kind = "miss" if reason else "ok" if got == it[2] else "wrong"
            with lock:
                counts[kind] += 1

    ts = [threading.Thread(target=writer) for _ in range(2)]
    ts += [threading.Thread(target=reader, args=(s, s % 2)) for s in range(4)]
    for t in ts:
        t.start()
    time.sleep(3)
    stop.set()
    for t in ts:
        t.join(30)
    assert counts["wrong"] == 0 and counts["ok"] > 0, counts
    st = pool.status()
    assert st["reused_slots"] > 20 and st["dropped_segments"] == 0
    peers.close()
    pool.close()


@pytest.mark.parametrize("p_lose", [0.0, 0.3, 1.0])
@pytest.mark.parametrize(
    "point, nth, background",
    [
        ("store.after_data", 60, False),
        ("store.after_put", 60, False),
        ("rotate.log_written", 6, True),
    ],
)
def test_power_loss_never_returns_wrong_bytes(
    root, tmp_path, point, nth, background, p_lose
):
    """Sectors of an overwrite may land over a live object, in any order."""
    journal = str(tmp_path / "journal")
    _, live = power_loss_child(
        root, journal, point, nth, 80, background=background, object_reuse=True
    )
    dst = str(tmp_path / "after")
    power_loss(read_journal(journal), root, dst, p_lose, 0)
    pool = make_pool(dst, object_reuse=True)
    for end in (80, 140):
        for i in range(end):
            reason, got = read_back(pool, item(i, size_of(i)))
            assert reason is not None or got == bytes(item(i, size_of(i))[2])
            assert reason is None or p_lose or i not in live or end > 80
        for i in range(end, 140):
            pool.store([item(i, size_of(i))])
    assert pool.status()["reused_slots"] > 0
    pool.close()


def test_free_ranges_below_the_capacity_evict_nothing(root):
    """A restart turns the rest of the open segment into a free range; using
    it must not retire anything while a new segment still fits."""
    pool = make_pool(root, object_reuse=True)
    put(pool, [0])
    pool.close()
    pool = make_pool(root, object_reuse=True)
    for i in range(1, FULL):
        put(pool, [i])
    assert keys_of(pool) == set(range(FULL))
    check_all(pool)
    pool.close()


def test_segment_tails_do_not_turn_reuse_off(root, monkeypatch):
    """Four objects leave 248 kB in each 2 MiB segment; together those tails
    are more than a segment, and none takes an object."""
    monkeypatch.setattr(pool_mod, "MIN_SEGMENT_BYTES", 2 << 20)
    size = 450 << 10
    pool = make_pool(root, object_reuse=True, capacity_bytes=40 << 20)
    for i in range(140):
        put(pool, [i], size)
    st = pool.status()
    assert st["dropped_segments"] == 0 and st["reused_slots"] >= 60
    assert keys_of(pool) == set(range(140 - 79, 140))
    check_all(pool, lambda i: size)
    pool.close()


def test_a_segment_that_failed_a_write_goes_first(root, io_plan):
    """Nothing more is placed in it, and once it is gone reuse goes on."""
    pool = make_pool(root, object_reuse=True)
    for i in range(FULL):
        put(pool, [i])
    seg = pool.lookup(item(1, 1)[0]).seg
    bad = io_plan.fail("pwrite", "/" + fmt.seg_name(seg), errno.EIO, times=None)
    done = [pool.store([item(i, QUARTER)])[1] for i in range(20, 50)]
    assert bad.hits == 1 and done.count(False) == 1
    st = pool.status()
    assert st["dropped_segments"] <= 1 and st["reused_slots"] >= 20
    check_all(pool)
    pool.close()


def test_a_store_into_a_free_range_finds_a_later_owner(root):
    """Without a DEL to log: the check covers every store. Its append may
    succeed, but nobody follows that log, so nothing is acknowledged."""
    pool = make_pool(root, object_reuse=True)
    put(pool, range(8))
    pool.delete([item(0, 1)[0]])
    path = os.path.join(root, "pools", "a", "super")
    cur = read_super_of(root, "a")
    name = fmt.log_name(cur.epoch + 1, 7, 0)
    fd = fmt.open_file(path, os.O_RDWR)
    fmt.write_super(fd, fmt.Super(cur.seq + 1, cur.epoch + 1, 7, name))
    os.close(fd)
    assert pool.store([item(20, QUARTER)]) == ([], False)
    assert pool.store([item(21, QUARTER)]) == ([], False)
    assert pool.lookup(item(20, 1)[0]) is None
    pool.close()


def test_a_range_is_overwritten_only_after_peers_could_know(root):
    """In a steady state every range was unlisted for ``peer_lag_s``."""
    lag = 0.2
    pool = make_pool(root, object_reuse=True, peer_lag_s=lag, capacity_bytes=6 * SEG)
    listed, gone, early = {}, {}, 0
    for i in range(80):
        ready = time.monotonic()
        put(pool, [i])
        now = {(e.seg, e.off): s for _, s, e in pool.live()}
        for at in listed.keys() - now.keys():
            gone[at] = time.monotonic()
        at = next(a for a, s in now.items() if key_index(s) == i)
        early += i >= 50 and ready - gone.get(at, 0) < lag - 0.04
        listed = now
        time.sleep(0.03)
    assert early == 0 and pool.status()["reused_slots"] > 40
    pool.close()


def test_a_pool_turned_over_faster_than_peers_look_goes_on_storing(root):
    pool = make_pool(root, object_reuse=True, peer_lag_s=60)
    for i in range(60):
        put(pool, [i])
    st = pool.status()
    assert st["reused_slots"] >= 40 and st["dropped_segments"] == 0
    check_all(pool)
    pool.close()


def test_a_large_object_costs_about_its_size(root, monkeypatch):
    """Small objects make room for large ones without a segment drop."""
    monkeypatch.setattr(pool_mod, "MIN_SEGMENT_BYTES", 4 << 20)
    pool = make_pool(root, object_reuse=True, capacity_bytes=40 << 20)
    for i in range(0, 200, 4):
        put(pool, range(i, i + 4), 256 << 10)
    small = len(keys_of(pool))
    for i in range(300, 306):
        put(pool, [i], 1 << 20)
    live = keys_of(pool)
    assert pool.status()["dropped_segments"] == 0
    assert live >= set(range(300, 306))
    assert small - len(live - set(range(300, 306))) <= 6 * 9  # 2x and one more
    pool.close()


def test_a_peers_hit_keeps_an_object(root):
    """The hit rides in the peer's own log; every other reader ignores it."""
    a = make_pool(root, object_reuse=True)
    b = make_pool(root, pool_id="b", object_reuse=True)
    at_a = PeerSet(root, "a", 1.0, start=False, owner=a)
    at_b = PeerSet(root, "b", 1.0, start=False, owner=b)
    at_c = PeerSet(root, "c", 1.0, start=False)
    put(b, [100])
    for i in range(FULL):
        put(a, [i])
    for ps in (at_a, at_b, at_c):
        ps.tick()
    b.note_hits(at_b, [item(i, 1)[0] for i in (0, 1)])
    for ps in (at_a, at_c):
        ps.tick()
    assert a.status()["peer_hits"] == 2
    assert at_c.lookup(item(0, 1)[0]) and at_c.lookup(item(100, 1)[0])
    for i in range(20, 24):
        put(a, [i])
    assert {0, 1} <= keys_of(a) and not {2, 3, 4, 5} & keys_of(a)
    b.close()
    b = make_pool(root, pool_id="b", object_reuse=True)  # replays the hits
    assert keys_of(b) == {100}
    assert [s for _, s, _ in native.read_pool(b.dir)] == [item(100, 1)[1]]
    for x in (at_a, at_b, at_c, a, b):
        x.close()


@pytest.mark.parametrize("seed", range(4))
def test_failed_log_and_super_io_leaves_no_two_objects_in_one_range(
    root, monkeypatch, io_plan, seed
):
    """After a failed append or super read the next log starts from the index:
    no replay finds an object whose DEL was lost, nor a store that failed."""
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    rng = random.Random(seed)
    pool = make_pool(root, object_reuse=True, peer_lag_s=0.02 * (seed % 2))
    n, failed = 0, 0
    for _ in range(300):
        op = rng.random()
        if op < 0.2:
            rng.choice(
                [
                    lambda: io_plan.fail("pwrite", LOG),
                    lambda: io_plan.after("pwrite", LOG),  # it landed
                    lambda: io_plan.fail("pread", SUPER),
                ]
            )()
        if op < 0.8:
            failed += not pool.store([item(n, QUARTER), item(n + 1, QUARTER)])[1]
            n += 2
        elif op < 0.95 and keys_of(pool):
            pool.delete([item(rng.choice(sorted(keys_of(pool))), 1)[0]])
        else:
            io_plan.rules.clear()
            put(pool, [n])  # a store that works: its log is the pool's
            n += 1
            before = keys_of(pool)
            pool.close()
            pool = make_pool(root, object_reuse=True, peer_lag_s=0.02 * (seed % 2))
            assert keys_of(pool) == before
            check_all(pool)
    assert failed > 5
    pool.close()
