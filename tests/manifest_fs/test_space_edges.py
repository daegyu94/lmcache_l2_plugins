# SPDX-License-Identifier: Apache-2.0
"""Space edges of one pool with ``object_reuse``."""

# Standard
import errno
import threading
import time

# Third Party
from engines import pool_mod
import diskfmt as fmt
from manifest_fs_helpers import (
    QUARTER,
    SEG,
    item,
    key_index,
    make_pool,
    read_back,
)
from native_seams import SEG as SEGF
import pytest

FULL = 12


def keys_of(pool) -> set:
    return {key_index(s) for _, s, _ in pool.live()}


def live_bytes(pool) -> int:
    return sum(e.alloc for _, _, e in pool.live())


def put(pool, ids, n=QUARTER):
    assert pool.store([item(i, n) for i in ids])[1]


def test_turning_reuse_on_after_restarts_keeps_the_objects(root):
    """Restarts without the option leave part-filled segments: at full file
    size they would exceed the capacity, and live objects would drop."""
    cap = 6 * SEG
    for i in range(12):  # 12 starts, one object each: half the pool
        pool = make_pool(root, capacity_bytes=cap)
        put(pool, [i])
        pool.close()
    pool = make_pool(root, capacity_bytes=cap, object_reuse=True)
    assert keys_of(pool) == set(range(12))
    used = pool.status()["used_bytes"]
    put(pool, [100])
    lost = set(range(12)) - keys_of(pool)
    dropped = pool.status()["dropped_segments"]
    pool.close()
    assert not lost, (used, cap, dropped, lost)
    assert used <= cap


def test_a_store_keeps_the_prefix_it_acknowledges(root):
    """Room for the rest of a batch is not taken from its head."""
    pool = make_pool(root, object_reuse=True)
    for i in range(FULL):
        put(pool, [i])
    stored, ok = pool.store([item(i, QUARTER) for i in (0, 1, 2, 100)])
    live = keys_of(pool)
    pool.close()
    assert ok and {0, 1, 2, 100} <= live, (ok, sorted(live))


@pytest.mark.parametrize(
    "small, large", [(64 << 10, 256 << 10), (252 << 10, 256 << 10)]
)
def test_retiring_ahead_counts_what_it_already_retired(root, monkeypatch, small, large):
    """Also ranges smaller than the object: else every store in the window
    retires the whole window again."""
    monkeypatch.setattr(pool_mod, "MIN_SEGMENT_BYTES", 4 << 20)
    cap = 64 << 20
    pool = make_pool(root, object_reuse=True, capacity_bytes=cap, peer_lag_s=5.0)
    n = 0
    while pool.status()["reused_slots"] == 0:
        put(pool, range(n, n + 8), small)
        n += 8
    before = live_bytes(pool)
    k = 16
    for i in range(k):
        put(pool, [10**6 + i], large)
    after = live_bytes(pool)
    st = pool.status()
    pool.close()
    # Written plus the documented idle (reuse rate x lag), and one more.
    assert before - after <= 2 * k * large + large, (
        before >> 10,
        after >> 10,
        (k * large) >> 10,
        st["dropped_segments"],
    )


def test_a_range_being_written_does_not_cost_a_segment(root, io_plan):
    """The largest hole cannot grow past a write in flight; another can."""
    pool = make_pool(
        root, object_reuse=True, capacity_bytes=6 * SEG, peer_lag_s=0, write_threads=4
    )
    for i in range(48):
        put(pool, [i], QUARTER // 2)
    cold = [3, 47, 46]  # 46 goes first; 47 is between its range and the end
    hot = [i for i in range(48) if i not in cold]
    pool.touch([item(i, 1)[0] for i in hot + cold])
    held = io_plan.block("pwrite", SEGF)
    t = threading.Thread(target=put, args=(pool, [100], QUARTER // 2))
    t.start()
    assert held.entered.wait(10)
    before = len(keys_of(pool))
    ok = pool.store([item(200, QUARTER)])[1]
    st, after = pool.status(), len(keys_of(pool))
    held.release.set()
    t.join(20)
    pool.close()
    assert ok and st["dropped_segments"] == 0, (st["dropped_segments"], before, after)


def test_a_replay_does_not_revive_a_replaced_entry(root, io_plan):
    """k is stored again with another layout (no DEL is logged, the PUT
    replaces it), its first range is reused, then the segment of the second PUT
    drops. A replay skips that PUT (no file) and must not list the first one
    again, over the object that took its range."""
    pool = make_pool(root, object_reuse=True, peer_lag_s=0)
    put(pool, [0, 1, 2, 3])  # segment 1
    put(pool, [4])  # segment 2
    old = pool.lookup(item(0, 1)[0])
    assert pool.store([item(0, QUARTER, fp=8)])[1]  # to segment 2
    second = pool.lookup(item(0, 1)[0])
    assert second.seg != old.seg
    for i in range(5, 100):
        put(pool, [i])
        if any((e.seg, e.off) == (old.seg, old.off) for _, _, e in pool.live()):
            break
    # Segment 2 fails a write, so it is the first to drop.
    io_plan.fail("pwrite", "/" + fmt.seg_name(second.seg), errno.EIO)
    for i in range(200, 240):
        pool.store([item(i, QUARTER)])
        if (
            all(e.seg != second.seg for _, _, e in pool.live())
            and (pool.status()["dropped_segments"])
        ):
            break
    before = {(s, e.seg, e.off) for _, s, e in pool.live()}
    assert pool.status()["dropped_segments"] == 1
    assert pool.lookup(item(0, 1)[0]) is None
    pool.close()
    pool = make_pool(root, object_reuse=True, peer_lag_s=0)
    after = {(s, e.seg, e.off) for _, s, e in pool.live()}
    revived = [(key_index(s), off) for s, _, off in after - before]
    # What it costs: ranges are handed out twice, acknowledged objects break.
    bad = set()
    for i in range(300, 330):
        put(pool, [i])
        pool.touch([item(i, 1)[0]])
        bad |= {k for k in keys_of(pool) - {0} if read_back(pool, item(k, QUARTER))[0]}
    pool.close()
    assert not revived and not bad, (revived, bad)


def test_a_batch_that_reuses_space_stays_spread_over_segments(root):
    """Some filesystems write one file at a time, so a batch must not pile up
    in one, whatever ranges next to each other have become free."""
    lag = 0.05
    kw = dict(object_reuse=True, streams=4, capacity_bytes=16 * SEG, peer_lag_s=lag)
    pool = make_pool(root, **kw)
    n, spread = 0, []
    for _ in range(40):
        for _ in range(3):  # a burst retires several objects of each segment
            stored, ok = pool.store([item(i, QUARTER) for i in range(n, n + 4)])
            assert ok
            if pool.status()["reused_slots"] > 32:
                spread.append(len({e.seg for _, e in stored}))
            n += 4
        time.sleep(1.2 * lag)  # all of them are ready, and merged if they touch
    pool.close()
    assert len(spread) > 20 and min(spread) == 4, spread
