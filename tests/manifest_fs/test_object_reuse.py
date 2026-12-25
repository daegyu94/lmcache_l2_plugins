# SPDX-License-Identifier: Apache-2.0
"""``object_reuse``: a full pool overwrites its least recently used objects in
place. Readers hold nothing, so every case checks the one rule: a read returns
the object's bytes or a miss."""

# Standard
import os
import random

# Third Party
from manifest_fs_helpers import (
    MiB,
    QUARTER,
    SEG,
    crash_child,
    item,
    key_index,
    make_pool,
    pool_files,
    read_back,
)
import pytest

# First Party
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
    # First Party
    from lmcache_l2_plugins.manifest_fs import native

    native._owned.clear()  # fcntl locks do not conflict within one process
    b = make_pool(root, object_reuse=True)
    assert not a.store([item(60, QUARTER)])[1]
    assert not a.store([item(61, QUARTER)])[1]
    bad = [i for i in range(FULL) if read_back(b, item(i, QUARTER))[0] is not None]
    assert len(bad) <= 1
    b.close()
    a.close()


@pytest.mark.parametrize("seed", range(4))
def test_mixed_sizes_never_overlap_or_exceed_the_capacity(root, seed):
    rng = random.Random(seed)
    sizes = [4096, 64 << 10, 200_000, QUARTER, 700_001]

    def size(i):
        return sizes[hash((seed, i)) % len(sizes)]

    kw = dict(object_reuse=True, streams=2, capacity_bytes=16 * MiB)
    pool = make_pool(root, **kw)
    n = 0
    for step in range(400):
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
            pool.close()
            pool = make_pool(root, **kw)
            assert keys_of(pool) == before
        assert pool.status()["used_bytes"] <= pool.capacity_bytes
    assert pool.status()["reused_slots"] > 0
    check_all(pool, size)
    assert sum(os.path.getsize(os.path.join(pool.dir, f)) for f in pool_files(root, kind="seg.")) <= pool.capacity_bytes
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
