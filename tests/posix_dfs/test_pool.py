# SPDX-License-Identifier: Apache-2.0
"""Owner pool: store, validated read, delete, quarantine, recovery, fencing.

Each test names the design invariant (I1 to I10) it enforces; the invariants
are listed in docs/design/posix_dfs/shared-l2.md.
"""

# Standard
from dataclasses import replace
import errno
import os
import random
import threading
import time

# Third Party
from posix_dfs_helpers import MiB, crash_child, item, make_pool, payload, read_back
import pytest

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs import pool as pool_mod
from lmcache_l2_plugins.posix_dfs.format import (
    BLOCK,
    PoolBusyError,
    PoolCorruptError,
    PoolMismatchError,
)
from lmcache_l2_plugins.posix_dfs.pool import PoolFencedError, object_bytes

SIZES = [1, 4095, 4096, 4097, 70_000, 128 * 1024, 200_000]


def _data_path(root, e, pool_id="a"):
    return os.path.join(root, "pools", pool_id, "data.%d" % e.file)


def _poke(root, e, offset, data, pool_id="a"):
    """Overwrite bytes of an object on disk, as a stray writer would."""
    fd = os.open(_data_path(root, e, pool_id), os.O_RDWR)
    try:
        os.pwrite(fd, data, e.off + offset)
    finally:
        os.close(fd)


def _check_partition(pool):
    """I7: every slab byte is in exactly one state, nothing overlaps."""
    ex = pool.extents()
    spans = sorted((f, o, n) for state in ex.values() for f, o, n in state)
    for (f1, o1, n1), (f2, o2, _) in zip(spans, spans[1:], strict=False):
        assert f1 != f2 or o1 + n1 <= o2, "extents overlap"
    total = sum(n for _, _, n in spans)
    assert total == pool.capacity_bytes
    assert sum(n for _, _, n in ex["quarantined"]) == pool.quarantined_bytes


# --------------------------------------------------------------------------
# Store and validated read (I1)
# --------------------------------------------------------------------------


@pytest.mark.parametrize("aligned", [True, False])
def test_mixed_sizes_in_one_batch_roundtrip(root, aligned):
    pool = make_pool(root)
    items = [item(i, n, aligned=aligned) for i, n in enumerate(SIZES)]
    stored, ok = pool.store(items)
    assert ok and [i for i, _ in stored] == list(range(len(SIZES)))
    for it in items:
        reason, data = read_back(pool, it)
        assert reason is None and data == bytes(it[2])
    pool.close()


def test_roundtrip_with_o_direct_on_a_disk_backed_dir(tmp_path):
    """On a disk filesystem O_DIRECT enforces alignment, which tmpfs does not:
    stores from aligned and unaligned buffers, reads and a replay all work."""
    try:
        pool = make_pool(str(tmp_path))
    except fmt.MountRefusedError:
        pytest.skip("tmp_path refuses O_DIRECT, which posix_dfs requires")
    items = [item(i, n, aligned=i % 2 == 0) for i, n in enumerate(SIZES)]
    stored, ok = pool.store(items)
    assert ok and len(stored) == len(SIZES)
    pool.close()
    pool = make_pool(str(tmp_path))
    for it in items:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_existing_keys_are_skipped(root):
    pool = make_pool(root)
    it = item(1, 5000)
    assert len(pool.store([it])[0]) == 1
    stored, ok = pool.store([it])
    assert stored == [] and ok
    pool.close()


def test_oversized_object_fails_the_whole_batch(root):
    pool = make_pool(root)
    with pytest.raises(ValueError):
        pool.store([item(1, 100), item(2, pool.max_object_bytes)])
    assert pool.lookup(item(1, 100)[0]) is None
    pool.close()


def test_overlong_key_fails_the_batch_without_fencing(root):
    """A key too long for one log block is refused before any write, so it
    never reaches the append (whose failures fence the pool)."""
    pool = make_pool(root)
    khash, _, src, fp = item(1, 100)
    long_key = "m@0@0@" + "x" * fmt.MAX_KEY_BYTES
    with pytest.raises(ValueError):
        pool.store([(khash, long_key, src, fp)])
    assert pool.fenced is None
    assert pool.store([item(2, 100)])[1]
    pool.close()


def test_new_log_is_written_not_sparse(root):
    """The preallocated log holds allocated blocks, so appends never need new
    space; the fill reads as the end of the log."""
    pool = make_pool(root)
    pdir = os.path.join(root, "pools", "a")
    log = [n for n in os.listdir(pdir) if n.startswith("log.")][0]
    st = os.stat(os.path.join(pdir, log))
    assert st.st_blocks * 512 >= st.st_size
    assert fmt.parse_block(b"\xff" * fmt.BLOCK, 1, 0) is None
    pool.close()


def test_load_requires_exact_length_and_fingerprint(root):
    """I1: a larger destination or another layout is a miss, not a partial load."""
    pool = make_pool(root)
    it = item(1, 10_000, fp=11)
    pool.store([it])
    khash = it[0]
    e = pool.lookup(khash)
    bigger = payload(10_000 + 4096, 0)
    assert pool.read(khash, e, bigger, 11, pool.clock.monotonic()) == "length"
    assert pool.read(khash, e, payload(10_000, 0), 12, pool.clock.monotonic()) == "fmt"
    assert read_back(pool, it)[0] is None  # a destination mismatch deletes nothing
    pool.close()


def test_load_never_writes_past_the_object(root):
    """I1: the tail goes through a bounce buffer; the L1 neighbour is intact."""
    pool = make_pool(root)
    it = item(1, 9000)
    pool.store([it])
    arena = payload(3 * BLOCK, 99)
    before = bytes(arena[9000:])
    dst = arena[:9000]
    e = pool.lookup(it[0])
    assert pool.read(it[0], e, dst, 7, pool.clock.monotonic()) is None
    assert bytes(dst) == bytes(it[2])
    assert bytes(arena[9000:]) == before
    pool.close()


@pytest.mark.parametrize(
    "where, expect",
    [
        (100, "header"),  # header body, CRC no longer matches
        (BLOCK, "crc"),  # first payload byte
        (BLOCK + 9000 - 1, "crc"),  # last payload byte, in the bounced tail
        (BLOCK + 5000, "crc"),  # middle of the payload
    ],
)
def test_corruption_is_a_miss_and_self_heals(root, where, expect):
    """I1: any flipped byte under a valid PUT is a miss; the key is deleted."""
    pool = make_pool(root)
    it = item(1, 9000)
    pool.store([it])
    e = pool.lookup(it[0])
    fd = os.open(_data_path(root, e), os.O_RDWR)
    old = os.pread(fd, 1, e.off + where)
    os.pwrite(fd, bytes([old[0] ^ 0x5A]), e.off + where)
    os.close(fd)
    assert read_back(pool, it)[0] == expect
    assert pool.lookup(it[0]) is None
    pool.close()


def test_header_from_another_object_is_a_generation_miss(root):
    """I1: a whole foreign header (same key, other gen) never validates."""
    pool = make_pool(root)
    it = item(1, 9000)
    pool.store([it])
    e = pool.lookup(it[0])
    _poke(root, e, 0, fmt.encode_header(it[0], replace(e, gen=e.gen + 1)))
    assert read_back(pool, it)[0] == "generation"
    pool.close()


def test_truncated_object_is_a_short_read(root):
    pool = make_pool(root, nfiles=1, capacity_bytes=MiB)
    it = item(1, 9000)
    pool.store([it])
    e = pool.lookup(it[0])
    os.truncate(_data_path(root, e), e.off + BLOCK)
    assert read_back(pool, it)[0] == "short"
    pool.close()


def test_slow_own_read_fails_closed(root, clock):
    """An own read that outlives G - delta is refused like a peer read."""
    pool = make_pool(root, clock)
    it = item(1, 5000)
    pool.store([it])
    e = pool.lookup(it[0])
    t0 = clock.monotonic()
    clock.advance(0.9 * pool.grace_s + 0.001)
    assert pool.read(it[0], e, payload(5000, 0), 7, t0) == "stale"
    pool.close()


# --------------------------------------------------------------------------
# Delete and quarantine (I2, I7)
# --------------------------------------------------------------------------


def test_deleted_extent_is_not_reused_before_grace(root, clock):
    """I2: a freed extent goes back to the allocator only G after its DEL."""
    pool = make_pool(root, clock, nfiles=1, capacity_bytes=MiB)
    big = pool.max_object_bytes - BLOCK
    fill = [item(i, big) for i in range(4)]
    assert pool.store(fill)[1]
    assert pool.store([item(10, big)])[1] is False  # full
    pool.delete([fill[0][0]])
    assert pool.quarantined_bytes == fmt.round_up(object_bytes(big), 4096)
    clock.advance(pool.grace_s - 0.01)
    assert pool.store([item(11, big)])[1] is False
    assert pool.status()["alloc_fail_quarantine"] >= 1
    clock.advance(0.02)
    assert pool.store([item(12, big)])[1] is True
    assert pool.quarantined_bytes == 0
    _check_partition(pool)
    pool.close()


def test_pinned_keys_survive_delete(root):
    pool = make_pool(root)
    it = item(1, 100)
    pool.store([it])
    assert pool.lookup(it[0], pin=True) is not None
    assert pool.delete([it[0]]) == []
    pool.unpin(it[0])
    assert len(pool.delete([it[0]])) == 1
    pool.close()


def test_random_operations_keep_every_byte_in_one_state(root, clock):
    """I7: property test over stores, deletes, time and restarts."""
    rng = random.Random(5)
    pool = make_pool(root, clock)
    keys: dict[bytes, tuple] = {}
    n = 0
    for _ in range(400):
        op = rng.random()
        if op < 0.5:
            batch = [item(n + j, rng.choice(SIZES)) for j in range(3)]
            n += 3
            for i, _ in pool.store(batch)[0]:
                keys[batch[i][0]] = batch[i]
        elif op < 0.8 and keys:
            victims = rng.sample(sorted(keys), min(len(keys), rng.randint(1, 4)))
            for k, _, _ in pool.delete(victims):
                del keys[k]
        elif op < 0.95:
            clock.advance(rng.random() * 0.6)
            pool.heartbeat()
        else:
            pool.close()
            pool = make_pool(root, clock)
            clock.advance(pool.grace_s + 0.01)  # clean close: G only
            pool.heartbeat()
        _check_partition(pool)
    assert {k for k, _, _ in pool.live()} == set(keys)
    for it in keys.values():
        assert read_back(pool, it)[0] is None
    pool.close()


# --------------------------------------------------------------------------
# Recovery (I2 takeover, I6, I8)
# --------------------------------------------------------------------------


def test_warm_restart_recovers_exactly_the_published_keys(root):
    """I8: after a clean close, replay yields exactly the published state."""
    pool = make_pool(root)
    items = [item(i, n) for i, n in enumerate(SIZES)]
    pool.store(items)
    pool.delete([items[0][0], items[3][0]])
    pool.close()
    pool = make_pool(root)
    want = {it[0] for j, it in enumerate(items) if j not in (0, 3)}
    assert {k for k, _, _ in pool.live()} == want
    for j, it in enumerate(items):
        assert read_back(pool, it)[0] == ("absent" if j in (0, 3) else None)
    pool.close()


@pytest.mark.parametrize("clean, hold", [(True, 1.0), (False, 1.0)])
def test_takeover_quarantines_all_free_space(root, clock, clean, hold):
    """I2: after start, no free byte is handed out before G; an unclean
    takeover has already waited out the old owner's lease."""
    crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(1, 5000)])
        if %r:
            pool.close()
        """
        % clean,
    )
    pool = make_pool(root, clock)
    assert pool.quarantined_bytes == pool.capacity_bytes - object_bytes(5000)
    clock.advance(hold - 0.01)
    pool.heartbeat()
    assert pool.store([item(2, 5000)])[1] is False
    clock.advance(0.02)
    assert pool.store([item(2, 5000)])[1] is True
    _check_partition(pool)
    pool.close()


def _unclean(root):
    """Leave a pool with one object (key 1) whose owner died without closing."""
    crash_child(root, "pool = make_pool(root)\npool.store([item(1, 5000)])\n")


def _logs(root):
    return sorted(
        n for n in os.listdir(os.path.join(root, "pools", "a")) if "log." in n
    )


def test_unclean_takeover_waits_before_it_replays_or_writes(root, clock):
    """§7.3: after an unclean close the new owner neither replays nor writes
    (stores, deletes, rotation) until the old owner's lease has run out."""
    _unclean(root)
    logs = _logs(root)
    pool = make_pool(root, clock, wait=False)
    assert pool.recovering and pool.status()["recovering"]
    sb = _super(root)
    assert sb.epoch == pool.epoch and sb.log_name == logs[-1]  # epoch bumped first
    clock.advance(pool.takeover_wait_s() - 0.01)
    pool.heartbeat()
    assert pool.recovering and pool.lookup(item(1, 5000)[0]) is None
    assert pool.store([item(2, 5000)]) == ([], False)
    assert pool.delete([item(1, 5000)[0]]) == []
    with pytest.raises(PoolFencedError):
        pool.rotate()
    assert _logs(root) == logs and _super(root).log_name == logs[-1]
    clock.advance(0.02)
    pool.heartbeat()
    assert not pool.recovering and pool.fenced is None
    assert read_back(pool, item(1, 5000))[0] is None
    assert _super(root).log_name not in logs
    clock.advance(pool.grace_s + 0.01)  # the takeover quarantine is G after it
    pool.heartbeat()
    assert pool.store([item(2, 5000)])[1]
    pool.close()


def test_clean_takeover_does_not_wait(root, clock):
    pool = make_pool(root, clock)
    pool.store([item(1, 5000)])
    pool.close()
    pool = make_pool(root, clock, wait=False)
    assert not pool.recovering
    assert read_back(pool, item(1, 5000))[0] is None
    pool.close()


def _block_data_writes(monkeypatch):
    """Hold every data write until the returned event is set."""
    entered, release = threading.Event(), threading.Event()
    real = pool_mod.write_object

    def wrapper(*args):
        entered.set()
        release.wait(30)
        return real(*args)

    monkeypatch.setattr(pool_mod, "write_object", wrapper)
    return entered, release


def test_close_drains_a_running_store_before_the_clean_close(root, clock, monkeypatch):
    """A store in its write loop finishes and publishes before ``clean_close``
    is written; stores that arrive during close are refused."""
    pool = make_pool(root, clock)
    entered, release = _block_data_writes(monkeypatch)
    result = []
    store = threading.Thread(target=lambda: result.append(pool.store([item(1, 5000)])))
    store.start()
    assert entered.wait(5)
    closer = threading.Thread(target=pool.close)
    closer.start()
    time.sleep(0.1)
    assert closer.is_alive()  # waiting for the store
    with pytest.raises(PoolFencedError):
        pool.store([item(2, 5000)])
    release.set()
    store.join(5)
    closer.join(5)
    assert result[0][1] and not closer.is_alive()
    assert _super(root).clean_close
    pool = make_pool(root, clock, wait=False)
    assert not pool.recovering
    assert read_back(pool, item(1, 5000)) == (None, bytes(item(1, 5000)[2]))
    pool.close()


def test_close_with_a_stuck_store_stays_unclean(root, clock, monkeypatch):
    """A store that outlasts the drain may still write, so the next owner
    must wait out the lease: no ``clean_close``."""
    pool = make_pool(root, clock, lease_s=0.4)
    entered, release = _block_data_writes(monkeypatch)
    result = []
    store = threading.Thread(target=lambda: result.append(pool.store([item(1, 5000)])))
    store.start()
    assert entered.wait(5)
    pool.close()  # gives up after lease_s / 2
    assert pool.fenced is not None and not _super(root).clean_close
    release.set()
    store.join(5)
    assert result == [([], False)]
    pool = make_pool(root, clock, wait=False)
    assert pool.recovering
    pool.close()


def test_takeover_wait_restarts_when_the_old_owner_overwrote_super(root, clock):
    """A late write of the old owner over both super copies may have renewed
    its lease, so the wait starts again from the rewrite (design §7.3)."""
    _unclean(root)
    pool = make_pool(root, clock, wait=False)
    sb = _super(root)
    old = replace(sb, epoch=sb.epoch - 1)
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    for copy in (0, 1):
        os.pwrite(fd, replace(old, seq=old.seq + 2 + copy).encode(), copy * BLOCK)
    os.close(fd)
    clock.advance(pool.takeover_wait_s())
    pool.heartbeat()
    assert pool.recovering and _super(root).epoch == pool.epoch  # rewritten
    clock.advance(pool.takeover_wait_s() - 0.01)
    pool.heartbeat()
    assert pool.recovering
    clock.advance(0.02)
    pool.heartbeat()
    assert not pool.recovering and pool.fenced is None
    assert read_back(pool, item(1, 5000))[0] is None
    pool.close()


def test_zombie_reuse_during_the_takeover_wait_is_replayed(root, clock, monkeypatch):
    """§7.4: a zombie that deletes X and reuses X's extent for Y while the new
    owner waits leaves both records in its log; the new owner replays them
    after the wait and indexes Y, not X."""
    size = 256 * 1024 - BLOCK  # four objects fill the only slab
    geo = dict(nfiles=1, capacity_bytes=MiB)
    a = make_pool(root, clock, **geo)
    x, *rest = [item(i, size) for i in range(4)]
    assert a.store([x, *rest])[1]
    ex = a.lookup(x[0])
    # A second owner in this process (a node-local lock), and a zombie that
    # never sees its epoch bump: only the lease bounds it.
    monkeypatch.setattr(pool_mod, "_owned", set())
    monkeypatch.setattr(a, "_check_super", lambda: None)
    b = make_pool(root, clock, wait=False, **geo)
    assert a.delete([x[0]])
    clock.advance(a.grace_s + 0.01)
    y = item(9, size)
    assert a.store([y])[1]
    ey = a.lookup(y[0])
    assert (ey.file, ey.off) == (ex.file, ex.off)  # X's extent, reused
    clock.advance(b.takeover_wait_s())
    b.heartbeat()
    assert not b.recovering
    assert b.lookup(x[0]) is None
    assert read_back(b, y) == (None, bytes(y[2]))
    with pytest.raises(PoolFencedError):  # A's lease has lapsed for good
        a.store([item(10, 100)])
    b.close()
    a.close()


def test_takeover_quarantine_starts_after_the_super_switch(root, clock, monkeypatch):
    """I2 (R3): space of entries recovery drops without a DEL waits G from the
    durable super that names the new log, however long the log write takes."""
    pool = make_pool(root, clock, nfiles=1, capacity_bytes=MiB)
    a = item(1, 5000)
    pool.store([a])
    e = pool.lookup(a[0])
    name = pool.status()["log_name"]
    pool.close()
    # A second, older PUT overlapping a's extent and twice its size: replay
    # keeps a and silently drops the loser, whose tail becomes free space.
    loser = replace(e, gen=e.gen - 1, alloc=2 * e.alloc)
    fd = os.open(os.path.join(root, "pools", "a", name), os.O_RDWR)
    nxt = _valid_blocks(fd, name)
    rec = fmt.encode_put(item(2, 1)[0], loser, item(2, 1)[1])
    os.pwrite(fd, fmt.pack_blocks([rec], int(name.split(".")[1]), nxt), nxt * BLOCK)
    os.close(fd)

    def slow_log_write(point):
        if point == "rotate.log_written":  # the compacted log written at start
            clock.advance(2)  # beyond G, within lease_s / 2

    monkeypatch.setattr(pool_mod, "fault_hook", slow_log_write)
    pool = make_pool(root, clock, nfiles=1, capacity_bytes=MiB)
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    assert [k for k, _, _ in pool.live()] == [a[0]]
    clock.advance(pool.grace_s - 0.01)
    assert pool.extents()["free"] == []
    clock.advance(0.02)
    free = pool.extents()["free"]
    assert (0, e.off + e.alloc, MiB - e.alloc) in free
    pool.close()


def _super(root):
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDONLY)
    try:
        return fmt.read_super(fd)
    finally:
        os.close(fd)


def _valid_blocks(fd, log_name):
    _, nxt, _ = fmt.read_log(fd, int(log_name.split(".")[1]), 0, 1 << 20)
    return nxt


def test_torn_last_log_block_loses_only_that_batch(root):
    """I8: a torn final block ends the log; earlier batches survive."""
    name = crash_child(
        root,
        """
        pool = make_pool(root)
        pool.store([item(1, 5000)])
        pool.store([item(2, 5000)])
        print(pool.status()["log_name"])
        """,
    ).strip()
    path = os.path.join(root, "pools", "a", name)
    fd = os.open(path, os.O_RDWR)
    last = _valid_blocks(fd, name) - 1
    os.pwrite(fd, b"\xff" * 16, last * BLOCK + 1000)
    os.close(fd)
    pool = make_pool(root)
    assert [k for k, _, _ in pool.live()] == [item(1, 5000)[0]]
    pool.close()


def test_gens_increase_strictly_across_restarts(root, clock):
    """I6: no (pool, gen) is reused, even after both super copies are clobbered."""
    seen = []
    for i in range(3):
        out = crash_child(
            root,
            """
            clock = FakeClock()
            pool = make_pool(root, clock)
            clock.advance(2)  # past the takeover quarantine (G = 1 s)
            pool.heartbeat()
            pool.store([item(%d, 100)])
            print(" ".join(str(e.gen) for _, _, e in pool.live()))
            """
            % i,
        )
        seen += [int(g) for g in out.split() if int(g) not in seen]
    # A zombie of epoch 1 overwrites both copies with its old state.
    sb = _super(root)
    stale = replace(sb, epoch=1, seq=sb.seq + 10)
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    for copy in (0, 1):
        os.pwrite(fd, replace(stale, seq=stale.seq + copy).encode(), copy * BLOCK)
    os.close(fd)
    pool = make_pool(root, clock)
    clock.advance(2)
    pool.heartbeat()
    pool.store([item(99, 100)])
    new = pool.lookup(item(99, 100)[0]).gen
    assert len(seen) == 3 and len(set(seen)) == 3
    assert seen == sorted(seen) and new > max(seen)
    assert pool.epoch > max(g >> 32 for g in seen)
    pool.close()


def test_torn_super_in_nonempty_pool_refuses_to_start(root):
    pool = make_pool(root)
    pool.store([item(1, 100)])
    pool.close()
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    os.pwrite(fd, bytes(2 * BLOCK), 0)
    os.close(fd)
    with pytest.raises(PoolCorruptError):
        make_pool(root)


def test_geometry_mismatch_is_refused(root):
    make_pool(root).close()
    with pytest.raises(PoolMismatchError):
        make_pool(root, nfiles=4)
    with pytest.raises(PoolMismatchError):
        make_pool(root, slab_bytes=2 * MiB, capacity_bytes=8 * MiB)


def test_second_owner_in_one_process_is_busy(root):
    pool = make_pool(root)
    with pytest.raises(PoolBusyError):
        make_pool(root)
    pool.close()
    make_pool(root).close()


# --------------------------------------------------------------------------
# Group commit (I4, I5, I7, I8)
# --------------------------------------------------------------------------


def _grouped_stores(pool, monkeypatch, batches, during_check=None):
    """Store ``batches`` from one thread each, all but the first in one group.

    The first store's ``super`` re-read blocks until every other store has
    returned from its data writes (and waits a little more, so they queue for
    the log); ``during_check`` runs at that point. Returns the ``store`` result
    per batch and how many super re-reads and PUT appends the stores made.
    """
    pool.clock.advance(pool.super_recheck_s)  # the first commit re-reads super
    arrived = threading.Semaphore(0)
    gate = {"first": True}
    counts = {"super": 0, "put": 0, "log": 0}
    real_read_super = fmt.read_super
    real_pwrite = fmt.pwrite_full

    def pwrite_full(fd, *args):
        if _is_log(fd):
            counts["log"] += 1
        return real_pwrite(fd, *args)

    def read_super(fd):
        counts["super"] += 1
        if gate["first"]:
            gate["first"] = False
            for _ in batches[1:]:
                arrived.acquire()
            time.sleep(0.2)  # let them reach the log lock
            if during_check is not None:
                during_check()
        return real_read_super(fd)

    def hook(point):
        if point == "store.after_data" and threading.current_thread().name != "s0":
            arrived.release()
        if point == "store.after_put":
            counts["put"] += 1

    monkeypatch.setattr(fmt, "read_super", read_super)
    monkeypatch.setattr(fmt, "pwrite_full", pwrite_full)
    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    results: list = [None] * len(batches)

    def run(i):
        results[i] = pool.store(batches[i])

    first = threading.Thread(target=run, args=(0,), name="s0")
    first.start()
    deadline = time.monotonic() + 5
    while counts["super"] == 0 and time.monotonic() < deadline:
        time.sleep(0.001)  # s0 is the leader of the first group
    rest = [
        threading.Thread(target=run, args=(i,), name="s%d" % i)
        for i in range(1, len(batches))
    ]
    for t in rest:
        t.start()
    for t in [first] + rest:
        t.join(30)
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    monkeypatch.setattr(fmt, "read_super", real_read_super)
    monkeypatch.setattr(fmt, "pwrite_full", real_pwrite)
    return results, counts


def test_concurrent_stores_share_one_super_check_and_one_append(root, monkeypatch):
    """Group commit: stores waiting for the log are published by one append."""
    pool = make_pool(root, capacity_bytes=16 * MiB)
    batches = [[item(10 * i + j, 3000 + i) for j in range(1 + i % 3)] for i in range(8)]
    results, counts = _grouped_stores(pool, monkeypatch, batches)
    # The second group commits within super_recheck_s of the first check.
    assert counts == {"super": 1, "put": 2, "log": 2}
    for b, (stored, ok) in zip(batches, results, strict=True):
        assert ok and [i for i, _ in stored] == list(range(len(b)))
    every = [it for b in batches for it in b]
    assert {k for k, _, _ in pool.live()} == {it[0] for it in every}
    assert pool.extents()["inflight"] == []
    _check_partition(pool)
    pool.close()
    pool = make_pool(root, capacity_bytes=16 * MiB)  # replay: no PUT lost or doubled
    assert sorted(k for k, _, _ in pool.live()) == sorted(it[0] for it in every)
    for it in every:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_failed_group_append_fails_every_batch_of_the_group(root, monkeypatch):
    pool = make_pool(root, capacity_bytes=16 * MiB)
    batches = [[item(i, 3000)] for i in range(6)]
    real = fmt.pwrite_full
    log_writes = []

    def second_append_lands_then_fails():
        def wrapper(fd, bufs, offset, total):
            real(fd, bufs, offset, total)
            if _is_log(fd):
                log_writes.append(offset)
                if len(log_writes) == 2:
                    raise OSError(errno.ENOSPC, "x")

        monkeypatch.setattr(fmt, "pwrite_full", wrapper)

    results, _ = _grouped_stores(
        pool, monkeypatch, batches, during_check=second_append_lands_then_fails
    )
    assert results[0][1]  # the first group was appended before the failure
    assert all(r == ([], False) for r in results[1:])
    assert pool.fenced is not None
    ex = pool.extents()
    assert ex["inflight"] == []
    assert len(ex["quarantined"]) >= 5  # the failed group's extents, never reused
    assert {k for k, _, _ in pool.live()} == {batches[0][0][0]}
    _check_partition(pool)
    pool.close()
    pool = make_pool(root, capacity_bytes=16 * MiB)
    # The failed group's PUTs landed, so its keys may come back; they must
    # load byte-exact.
    live = {k for k, _, _ in pool.live()}
    assert batches[0][0][0] in live and live <= {b[0][0] for b in batches}
    for b in batches:
        if b[0][0] in live:
            assert read_back(pool, b[0]) == (None, bytes(b[0][2]))
    pool.close()


def test_data_write_failure_fails_only_its_batch_in_a_group(root, monkeypatch):
    pool = make_pool(root, capacity_bytes=16 * MiB)
    bad = item(99, 5000)
    batches = [[item(0, 3000)], [item(1, 3000), bad], [item(2, 3000)], [item(3, 3000)]]
    _fail_once(
        monkeypatch,
        pool_mod,
        "write_object",
        OSError(errno.ENOSPC, "x"),
        when=lambda fd, khash, *a: khash == bad[0],
    )
    results, counts = _grouped_stores(pool, monkeypatch, batches)
    assert counts["put"] == 2
    assert [r[1] for r in results] == [True, False, True, True]
    assert [i for i, _ in results[1][0]] == [0]  # the good object still publishes
    assert pool.fenced is None
    assert {k for k, _, _ in pool.live()} == {b[0][0] for b in batches}
    assert pool.extents()["inflight"] == []
    _check_partition(pool)
    pool.close()


def test_fence_during_a_group_publishes_none_of_it(root, monkeypatch):
    """I5: the group's super re-read sees a newer owner; nothing is appended."""
    pool = make_pool(root, capacity_bytes=16 * MiB)
    batches = [[item(i, 3000)] for i in range(5)]

    def takeover():
        sb = _super(root)
        fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
        newer = replace(sb, epoch=sb.epoch + 1, seq=sb.seq + 1)
        os.pwrite(fd, newer.encode(), (newer.seq % 2) * BLOCK)
        os.close(fd)

    results, counts = _grouped_stores(pool, monkeypatch, batches, during_check=takeover)
    # The first group's own check already read the newer super.
    assert counts["put"] == 0 and counts["log"] == 0
    assert all(r == ([], False) for r in results)
    assert pool.fenced is not None
    assert pool.live() == [] and pool.extents()["inflight"] == []
    _check_partition(pool)
    pool.close()


def test_error_after_the_append_fences_before_extents_return(root, monkeypatch):
    """I7: PUTs that may have landed keep their extents from any new write."""
    pool = make_pool(root)

    def hook(point):
        if point == "store.after_put":
            raise RuntimeError("injected")

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    with pytest.raises(RuntimeError):
        pool.store([item(1, 3000)])
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    assert pool.fenced is not None
    assert pool.extents()["inflight"] == []
    with pytest.raises(PoolFencedError):
        pool.store([item(2, 3000)])
    pool.close()


def test_lease_expiring_before_the_append_fails_the_batch(root, clock, monkeypatch):
    """I5: the lease is re-checked right before the publishing append."""
    pool = make_pool(root, clock)

    def hook(point):
        if point == "store.after_data":
            clock.advance(pool.lease_s / 2)

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    assert pool.store([item(1, 3000)]) == ([], False)
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    assert pool.live() == [] and pool.extents()["inflight"] == []
    pool.heartbeat()  # a lapsed lease is never renewed
    assert pool.fenced is not None
    with pytest.raises(PoolFencedError):
        pool.store([item(2, 3000)])
    _check_partition(pool)
    pool.close()


def test_rotation_inside_a_group_append_keeps_every_key(root, monkeypatch):
    """I8: a group that fills the log rotates it and lands in the new one."""
    monkeypatch.setattr(pool_mod, "LOG_BLOCKS", 3)
    pool = make_pool(root, capacity_bytes=16 * MiB)
    first = [[item(i, 100)] for i in range(2)]
    for b in first:
        assert pool.store(b)[1]
    # 200 records of ~170 B fill about 9 blocks; the first log holds 8 (8x
    # its one-block snapshot), 3 of them used.
    batches = [[item(1000 + 10 * i + j, 100) for j in range(10)] for i in range(20)]
    rotations = pool.status()["rotations"]
    results, counts = _grouped_stores(pool, monkeypatch, batches)
    assert all(ok for _, ok in results)
    assert pool.status()["rotations"] > rotations
    every = [it for b in first + batches for it in b]
    assert {k for k, _, _ in pool.live()} == {it[0] for it in every}
    pool.close()
    pool = make_pool(root, capacity_bytes=16 * MiB)
    assert sorted(k for k, _, _ in pool.live()) == sorted(it[0] for it in every)
    pool.close()


# --------------------------------------------------------------------------
# Rotation (I8)
# --------------------------------------------------------------------------


def test_rotation_keeps_every_published_key_under_concurrent_stores(root):
    pool = make_pool(root, capacity_bytes=16 * MiB)
    stop = threading.Event()
    published: list = []

    def writer(base):
        i = 0
        while not stop.is_set() and i < 200:
            it = item(base + i, 1000 + i)
            if pool.store([it])[0]:
                published.append(it)
            i += 1

    threads = [threading.Thread(target=writer, args=(b,)) for b in (0, 10_000)]
    for t in threads:
        t.start()
    for _ in range(10):
        pool.rotate()
    stop.set()
    for t in threads:
        t.join()
    assert pool.status()["rotations"] == 10
    live = {k for k, _, _ in pool.live()}
    assert live == {it[0] for it in published}
    pool.close()
    pool = make_pool(root, capacity_bytes=16 * MiB)
    assert {k for k, _, _ in pool.live()} == live
    for it in published[::20]:
        assert read_back(pool, it)[0] is None
    pool.close()


def test_size_rotation_triggers_and_old_logs_are_unlinked_after_grace(
    root, clock, monkeypatch
):
    monkeypatch.setattr(pool_mod, "MIN_ROTATE_BLOCKS", 4)
    pool = make_pool(root, clock)
    for i in range(12):
        pool.store([item(i, 100)])
        pool.delete([item(i, 100)[0]])
    assert pool.status()["rotations"] >= 1
    logs = lambda: sorted(n for n in os.listdir(pool.dir) if n.startswith("log."))  # noqa: E731
    assert len(logs()) > 1
    clock.advance(pool.grace_s + 0.01)
    pool.heartbeat()
    assert logs() == [pool.status()["log_name"]]
    pool.close()


def test_log_names_strictly_increase_across_rotations_with_unlinks(root, clock):
    """Design §3: log names are never reused, also once older logs are gone."""
    pool = make_pool(root, clock)
    names = [pool.status()["log_name"]]
    for _ in range(4):
        pool.rotate()
        clock.advance(pool.grace_s + 0.01)
        pool.heartbeat()  # unlinks the previous log
        names.append(pool.status()["log_name"])
    nums = [tuple(int(p) for p in n.split(".")[1:]) for n in names]
    assert nums == sorted(set(nums)), names
    pool.close()


# --------------------------------------------------------------------------
# Fencing (I5) and zombie writes
# --------------------------------------------------------------------------


def test_higher_epoch_in_super_fences_the_owner(root):
    pool = make_pool(root)
    pool.store([item(1, 100)])
    sb = _super(root)
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    newer = replace(sb, epoch=sb.epoch + 1, seq=sb.seq + 1)
    os.pwrite(fd, newer.encode(), (newer.seq % 2) * BLOCK)
    os.close(fd)
    pool.heartbeat()
    assert pool.fenced is not None
    with pytest.raises(PoolFencedError):
        pool.store([item(2, 100)])
    assert pool.lookup(item(1, 100)[0]) is None
    pool.close()


def test_commit_rereads_super_at_most_once_per_recheck_interval(
    root, clock, monkeypatch
):
    """A newer owner is caught by the first commit super_recheck_s after the
    last check."""
    pool = make_pool(root, clock)
    clock.advance(pool.super_recheck_s)  # past the check at start
    reads = []
    real = fmt.read_super

    def counted(fd):
        reads.append(fd)
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", counted)
    assert pool.store([item(1, 100)])[1]
    assert pool.store([item(2, 100)])[1]  # same instant: no re-read
    assert len(reads) == 1
    sb = _super(root)
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    newer = replace(sb, epoch=sb.epoch + 1, seq=sb.seq + 1)
    os.pwrite(fd, newer.encode(), (newer.seq % 2) * BLOCK)
    os.close(fd)
    clock.advance(pool.super_recheck_s * 0.99)
    assert pool.store([item(3, 100)])[1]  # within the interval: published
    clock.advance(pool.super_recheck_s * 0.02)
    assert pool.store([item(4, 100)]) == ([], False)
    own = [r for r in reads if r == reads[0]]  # _super() reads through its own fd
    assert len(own) == 2 and pool.fenced is not None
    monkeypatch.undo()
    pool.close()


def test_stale_heartbeat_refuses_batches(root, clock):
    pool = make_pool(root, clock)
    clock.advance(pool.lease_s / 2)
    with pytest.raises(PoolFencedError):
        pool.store([item(1, 100)])
    pool.heartbeat()  # sticky: a successor may have waited the lease out
    assert pool.fenced is not None
    with pytest.raises(PoolFencedError):
        pool.store([item(1, 100)])
    pool.close()


def test_eio_on_heartbeat_self_fences(root, monkeypatch):
    pool = make_pool(root)

    def broken(fd):
        raise OSError(errno.EIO, "lost lock")

    monkeypatch.setattr(fmt, "read_super", broken)
    pool.heartbeat()
    assert pool.fenced is not None
    with pytest.raises(PoolFencedError):
        pool.store([item(1, 100)])
    monkeypatch.undo()
    pool.close()


def test_lower_epoch_written_by_a_zombie_is_overwritten(root):
    pool = make_pool(root)
    sb = _super(root)
    fd = os.open(os.path.join(root, "pools", "a", "super"), os.O_RDWR)
    for copy in (0, 1):
        os.pwrite(
            fd,
            replace(sb, epoch=sb.epoch - 1, seq=sb.seq + 5 + copy).encode(),
            copy * BLOCK,
        )
    os.close(fd)
    pool.heartbeat()
    assert pool.fenced is None
    assert _super(root).epoch == pool.epoch
    pool.close()


@pytest.mark.parametrize("partial", [False, True])
def test_zombie_late_write_into_reused_extent_is_a_miss(root, clock, partial):
    """A zombie's retransmitted write over a reused extent never validates.

    The old incarnation stored and deleted X, then died; the new owner reuses
    the extent for Y after the takeover quarantine; then X's bytes (whole, or
    only a middle slice) land late. Y's load must be a miss.
    """
    out = crash_child(
        root,
        """
        pool = make_pool(root, nfiles=1, capacity_bytes=MiB)
        x = item(1, 3 * 4096)
        pool.store([x])
        e = pool.lookup(x[0])
        pool.delete([x[0]])
        print(e.off, e.alloc)
        """,
    )
    off, alloc = map(int, out.split())
    fd = os.open(os.path.join(root, "pools", "a", "data.0"), os.O_RDONLY)
    stale = os.pread(fd, object_bytes(3 * BLOCK), off)
    os.close(fd)
    pool = make_pool(root, clock, nfiles=1, capacity_bytes=MiB)
    clock.advance(pool.grace_s + 0.01)
    pool.heartbeat()
    y = item(2, 3 * BLOCK)
    pool.store([y])
    ey = pool.lookup(y[0])
    assert (ey.off, ey.alloc) == (off, alloc)  # best fit reuses the hole
    if partial:
        _poke(root, ey, 2 * BLOCK, stale[2 * BLOCK : 3 * BLOCK])
        assert read_back(pool, y)[0] == "crc"
    else:
        _poke(root, ey, 0, stale)
        assert read_back(pool, y)[0] == "generation"
    assert pool.lookup(y[0]) is None
    pool.close()


# --------------------------------------------------------------------------
# Startup checks
# --------------------------------------------------------------------------


@pytest.mark.parametrize("err", [errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOLCK])
def test_mount_without_fcntl_locks_is_refused(root, monkeypatch, err):
    def no_locks(fd, cmd, *args):
        raise OSError(err, os.strerror(err))

    monkeypatch.setattr(pool_mod.fcntl, "lockf", no_locks)
    with pytest.raises(fmt.MountRefusedError, match="fcntl locks do not work"):
        make_pool(root)
    assert not os.path.exists(os.path.join(root, "pools", "a", "data.0"))


def test_o_direct_einval_is_refused_on_any_mount(root, monkeypatch):
    def refuse(fd, offset):
        raise OSError(errno.EINVAL, "no O_DIRECT")

    monkeypatch.setattr(fmt, "probe_direct", refuse)
    with pytest.raises(fmt.MountRefusedError, match="O_DIRECT is required"):
        make_pool(root)
    assert not os.path.exists(os.path.join(root, "pools", "a", "data.0"))


# --------------------------------------------------------------------------
# Error injection (not crashes): a failed log or super write fences (I3, I8)
# --------------------------------------------------------------------------


def _fail_once(monkeypatch, module, name, err, when=lambda *a: True):
    """Make ``module.name`` raise ``err`` on its first call where ``when`` holds."""
    real = getattr(module, name)
    state = {"done": False}

    def wrapper(*args, **kwargs):
        if not state["done"] and when(*args):
            state["done"] = True
            raise err
        return real(*args, **kwargs)

    monkeypatch.setattr(module, name, wrapper)
    return state


def _is_log(fd, *_):
    return "/log." in os.readlink("/proc/self/fd/%d" % fd)


def _land_then_fail(monkeypatch, err):
    """Make the next log write land, then raise ``err`` as if it had not."""
    real = fmt.pwrite_full
    state = {"done": False}

    def wrapper(fd, bufs, offset, total):
        real(fd, bufs, offset, total)
        if not state["done"] and _is_log(fd):
            state["done"] = True
            raise err

    monkeypatch.setattr(fmt, "pwrite_full", wrapper)


def test_failed_rotation_super_write_fences_and_keeps_the_old_log(root, monkeypatch):
    """M1: the super naming the new log failed; the owner must not adopt it."""
    pool = make_pool(root)
    a, b = item(1, 5000), item(2, 5000)
    pool.store([a, b])
    old_log = pool.status()["log_name"]
    _fail_once(monkeypatch, fmt, "write_super", OSError(errno.ETIMEDOUT, "soft"))
    with pytest.raises(PoolFencedError):
        pool.rotate()
    assert pool.fenced is not None
    assert pool.status()["log_name"] == old_log
    assert pool.delete([a[0]]) == []  # no write after the fence
    pool.heartbeat()  # must not publish the new log name either
    assert _super(root).log_name == old_log
    pool.close()
    pool = make_pool(root)
    assert {k for k, _, _ in pool.live()} == {a[0], b[0]}
    pool.close()


@pytest.mark.parametrize("err", [errno.ENOSPC, errno.EDQUOT, errno.ETIMEDOUT])
def test_failed_log_append_fences_and_never_reuses_its_blocks(root, monkeypatch, err):
    """M2: blocks of a failed append may have landed; nothing may overwrite them."""
    pool = make_pool(root, capacity_bytes=16 * MiB)
    batch = [item(i, 100) for i in range(60)]
    _land_then_fail(monkeypatch, OSError(err, "log write"))
    stored, ok = pool.store(batch)
    assert stored == [] and not ok
    assert pool.fenced is not None
    with pytest.raises(PoolFencedError):
        pool.store([item(100, 100)])
    pool.close()
    pool = make_pool(root, capacity_bytes=16 * MiB)
    # The batch's data and PUTs did land, so they may come back; whatever
    # comes back must load byte-exact, and nothing else appears.
    live = {k for k, _, _ in pool.live()}
    assert live <= {it[0] for it in batch}
    for it in batch:
        if it[0] in live:
            assert read_back(pool, it) == (None, bytes(it[2]))
    _check_partition(pool)
    pool.close()


def test_failed_del_append_fences(root, monkeypatch):
    pool = make_pool(root)
    a = item(1, 5000)
    pool.store([a])
    _land_then_fail(monkeypatch, OSError(errno.ENOSPC, "x"))
    pool.delete([a[0]])
    assert pool.fenced is not None
    assert pool.delete([item(2, 1)[0]]) == []
    pool.close()


def _spy_syncs(monkeypatch):
    """Record the file name of every fdatasync."""
    synced = []
    real = os.fdatasync

    def spy(fd):
        synced.append(os.readlink("/proc/self/fd/%d" % fd).rsplit("/", 1)[1])
        real(fd)

    monkeypatch.setattr(os, "fdatasync", spy)
    return synced


def test_data_is_never_synced_and_every_append_is(root, monkeypatch):
    """I4: no store syncs a data file; each PUT and DEL append and each
    super write is synced, once."""
    pool = make_pool(root)
    synced = _spy_syncs(monkeypatch)
    batch = [item(i, 70_000) for i in range(4)]  # round-robin over both files
    assert pool.store(batch)[1]
    assert pool.store([item(9, 5000)])[1]
    pool.delete([batch[0][0]])
    log = pool.status()["log_name"]
    assert synced == [log] * 3
    pool.heartbeat()
    assert synced == [log] * 3 + ["super"]
    pool.close()


def test_align_bytes_places_every_extent_on_its_boundary(root):
    """Extents start and end on ``align_bytes``; the geometry is fixed."""
    align = 64 << 10
    pool = make_pool(root, align_bytes=align)
    items = [item(i, n) for i, n in enumerate([1, 5000, 70_000, 130_000])]
    assert pool.store(items)[1]
    for _, off, n in pool.extents()["live"]:
        assert off % align == 0 and n % align == 0
    pool.close()
    with pytest.raises(PoolMismatchError):
        make_pool(root)  # 4 KiB
    pool = make_pool(root, align_bytes=align)
    for it in items:
        assert read_back(pool, it) == (None, bytes(it[2]))
    pool.close()


def test_misaligned_geometry_is_rejected(root):
    with pytest.raises(ValueError):
        make_pool(root, align_bytes=6 << 10)
    with pytest.raises(ValueError):
        make_pool(root, align_bytes=3 * MiB // 4)  # does not divide the slab


def test_clean_close_syncs_data_and_log_first(root, monkeypatch):
    """I4: data files and the log are synced before ``clean_close`` is written."""
    pool = make_pool(root)
    pool.store([item(1, 5000)])
    order = []
    real_sync, real_super = os.fdatasync, fmt.write_super

    def spy(fd):
        order.append(os.readlink("/proc/self/fd/%d" % fd).rsplit("/", 1)[1])
        real_sync(fd)

    def spy_super(fd, sb):
        order.append("clean_close" if sb.clean_close else "super write")
        real_super(fd, sb)

    monkeypatch.setattr(os, "fdatasync", spy)
    monkeypatch.setattr(fmt, "write_super", spy_super)
    log = pool.status()["log_name"]
    pool.close()
    assert sorted(order[:3]) == sorted(["data.0", "data.1", log])
    assert order[3:] == ["clean_close", "super"]


def test_failed_sync_at_close_leaves_the_close_unclean(root, clock, monkeypatch):
    """A sync failure at close must not record ``clean_close``: the next start
    waits out the lease before it replays."""
    pool = make_pool(root, clock)
    pool.store([item(1, 5000)])
    _fail_once(monkeypatch, os, "fdatasync", OSError(errno.EIO, "x"))
    pool.close()
    monkeypatch.undo()
    assert _super(root).clean_close is False
    pool = make_pool(root, clock, wait=False)
    assert pool.recovering and read_back(pool, item(1, 5000))[0] == "absent"
    clock.advance(pool.takeover_wait_s())
    pool.heartbeat()
    assert read_back(pool, item(1, 5000))[0] is None
    pool.close()


def test_heartbeat_survives_unlink_errors(root, clock, monkeypatch):
    """M3: an unlink error (NFS silly-rename, EACCES) must not stop the heartbeat
    nor make the next one fail."""
    pool = make_pool(root, clock)
    tried = []

    def busy(path):
        tried.append(path)
        raise OSError(errno.EBUSY, "silly rename")

    monkeypatch.setattr(os, "unlink", busy)
    pool.rotate()  # schedules the old log's unlink after G
    clock.advance(pool.grace_s + 0.01)
    pool.heartbeat()  # raises inside the unlink, must not escape
    assert tried
    clock.advance(pool.lease_s / 2 - 0.1)
    pool.heartbeat()
    assert pool.fenced is None
    assert pool.status()["heartbeat_age_s"] == 0
    assert pool.store([item(1, 100)])[1]
    monkeypatch.undo()
    pool.close()


def test_heartbeat_thread_keeps_running_after_an_error(root, monkeypatch):
    """M3: the heartbeat thread logs and carries on after an unexpected error."""
    calls = []
    real = pool_mod.OwnerPool.heartbeat

    def flaky(self):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("unexpected")
        real(self)

    monkeypatch.setattr(pool_mod.OwnerPool, "heartbeat", flaky)
    pool = make_pool(root, clock=pool_mod.Clock(), lease_s=0.6, heartbeat=True)
    deadline = time.monotonic() + 10
    while len(calls) < 3:
        assert time.monotonic() < deadline
        time.sleep(0.05)
    pool.close()


def test_writes_past_half_lease_are_refused_everywhere(root, clock):
    """S3: delete, rotation and close check the lease age too."""
    pool = make_pool(root, clock)
    a = item(1, 100)
    pool.store([a])
    name = pool.status()["log_name"]
    clock.advance(pool.lease_s / 2)
    assert pool.delete([a[0]]) == []
    with pytest.raises(PoolFencedError):
        pool.rotate()
    seq = _super(root).seq
    pool.close()
    sb = _super(root)
    assert sb.seq == seq and not sb.clean_close and sb.log_name == name


def test_lease_that_outlasts_the_freshness_window_is_refused(root):
    """Commits re-read super every lease_s / 60, which must stay below G - delta."""
    with pytest.raises(ValueError, match="lease_s / 60"):
        make_pool(root, grace_s=1.0, lease_s=54.0)  # 0.9 s, not below 0.9 G
    make_pool(root, grace_s=1.0, lease_s=53.0).close()


def _fail_new_log_writes(monkeypatch, pool, err):
    """Fail every write to a log other than the pool's current one."""
    real = fmt.pwrite_full
    state = {"on": True, "failed": 0}

    def wrapper(fd, bufs, offset, total):
        path = os.readlink("/proc/self/fd/%d" % fd)
        current = pool.status()["log_name"]
        if state["on"] and "/log." in path and not path.endswith("/" + current):
            state["failed"] += 1
            raise OSError(err, os.strerror(err))
        return real(fd, bufs, offset, total)

    monkeypatch.setattr(fmt, "pwrite_full", wrapper)
    return state


def test_enospc_during_rotation_leaves_no_log_and_backs_off(root, clock, monkeypatch):
    """A rotation that fails to write its new log (a full filesystem) removes
    it, does not fence, and is retried only after ROTATE_RETRY_S."""
    monkeypatch.setattr(pool_mod, "MIN_ROTATE_BLOCKS", 4)
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 1.0)
    pool = make_pool(root, clock)
    logs = _logs(root)
    full = _fail_new_log_writes(monkeypatch, pool, errno.ENOSPC)
    for i in range(12):
        assert pool.store([item(i, 100)])[1]
        pool.delete([item(i, 100)[0]])
    assert pool.fenced is None and _logs(root) == logs
    assert full["failed"] == 1  # one attempt, then the backoff
    full["on"] = False
    clock.advance(1.0)
    pool.heartbeat()
    pool.store([item(99, 100)])
    assert pool.status()["rotations"] == 1
    assert pool.status()["log_name"] not in logs
    pool.close()


@pytest.mark.parametrize("err", [errno.EIO, errno.ESTALE])
def test_io_error_during_rotation_fences_like_a_store(root, monkeypatch, err):
    """A rotation failing with a fencing errno fences, as the store path does;
    only errors such as ENOSPC back off."""
    monkeypatch.setattr(pool_mod, "MIN_ROTATE_BLOCKS", 4)
    pool = make_pool(root)
    logs = _logs(root)
    _fail_new_log_writes(monkeypatch, pool, err)
    for i in range(12):
        if pool.fenced is not None:
            break
        pool.store([item(i, 100)])
        pool.delete([item(i, 100)[0]])
    assert pool.fenced is not None and "I/O error" in pool.fenced
    assert _logs(root) == logs  # the failed new log was removed first
    with pytest.raises(PoolFencedError):
        pool.store([item(99, 100)])
    pool.close()


def test_failed_rotation_whose_log_cannot_be_removed_fences(root, monkeypatch):
    """A new log left behind could hold a complete snapshot newer than the
    log later appends would go to: the owner stops appending instead."""
    pool = make_pool(root)
    pool.store([item(1, 100)])
    _fail_new_log_writes(monkeypatch, pool, errno.ENOSPC)
    _fail_once(monkeypatch, os, "unlink", OSError(errno.EIO, "io"))
    with pytest.raises(OSError):
        pool.rotate()
    assert pool.fenced is not None
    pool.close()


def test_old_log_is_unlinked_even_if_closing_it_fails(root, clock, monkeypatch):
    """Once super names the new log, an error closing the old log's fd
    neither fails the rotation nor leaks the old log."""
    pool = make_pool(root, clock)
    pool.store([item(1, 100)])
    old = pool.status()["log_name"]
    real = os.close

    def close(fd):
        is_old = os.readlink("/proc/self/fd/%d" % fd).endswith(old)
        real(fd)  # Linux frees the fd even when close reports an error
        if is_old:
            raise OSError(errno.EIO, "io")

    monkeypatch.setattr(os, "close", close)
    pool.rotate()
    monkeypatch.setattr(os, "close", real)
    assert pool.status()["log_name"] != old and pool.fenced is None
    clock.advance(pool.grace_s + 0.01)
    pool.heartbeat()
    assert old not in _logs(root)
    pool.close()


@pytest.mark.parametrize("orphan", ["fill", "partial", "empty"])
def test_takeover_skips_a_newer_log_without_a_complete_snapshot(root, clock, orphan):
    """§6.1 step 5: a log newer than the current one that a rotation left
    behind before its fdatasync (0xFF fill, a snapshot prefix, an empty file)
    is not replayed; the takeover keeps the current log's index."""
    _unclean(root)
    pdir = os.path.join(root, "pools", "a")
    current = _super(root).log_name
    epoch = int(current.split(".")[1])
    name = "log.%d.%d" % (epoch, int(current.split(".")[2]) + 1)
    if orphan == "fill":
        data = b"\xff" * (4 * BLOCK)
    elif orphan == "partial":  # PUTs of the snapshot, its end record not yet
        data = fmt.pack_blocks([fmt.encode_del(1, b"\0" * 16)], epoch, 0)
    else:
        data = b""
    with open(os.path.join(pdir, name), "wb") as f:
        f.write(data)
    pool = make_pool(root, clock)
    assert read_back(pool, item(1, 5000)) == (None, bytes(item(1, 5000)[2]))
    pool.close()


def test_close_returns_when_the_heartbeat_hangs(root, monkeypatch):
    """A heartbeat stuck in super I/O (a hung hard mount) does not hang
    close(): it returns after lease_s / 2 with the pool fenced and unclean."""
    pool = make_pool(root, clock=pool_mod.Clock(), lease_s=0.6, heartbeat=True)
    release, entered = threading.Event(), threading.Event()
    real = fmt.read_super

    def hang(fd):
        if threading.current_thread().name == "posix-dfs-heartbeat":
            entered.set()
            release.wait(60)
        return real(fd)

    monkeypatch.setattr(fmt, "read_super", hang)
    assert entered.wait(30)
    t0 = time.monotonic()
    pool.close()
    assert time.monotonic() - t0 < 20  # lease_s / 2, far from the 60 s hang
    assert pool.fenced is not None
    release.set()
    monkeypatch.undo()
    assert not _super(root).clean_close


def test_last_block_padding_is_zero_after_a_longer_tail(tmp_path):
    """The padding after an object's last bytes never holds an earlier object's."""
    pool = make_pool(str(tmp_path))
    try:
        stored, ok = pool.store([item(1, 4096 + 4000), item(2, 4096 + 10)])
        assert ok and len(stored) == 2
        e = pool.lookup(item(2, 1)[0])
        with open(_data_path(str(tmp_path), e), "rb") as f:
            f.seek(e.off + BLOCK + 4096)
            last = f.read(BLOCK)
        assert last[10:] == bytes(BLOCK - 10)
        for it in (item(1, 4096 + 4000), item(2, 4096 + 10)):
            assert read_back(pool, it) == (None, bytes(it[2]))
    finally:
        pool.close()


def test_a_lowered_grace_keeps_the_old_quarantine(root, clock):
    """I2 across a restart: readers may still apply the old G, so free space
    and new deletes wait the larger of the old and the new G."""
    crash_child(root, "pool = make_pool(root, grace_s=3.0)\npool.close()\n")
    pool = make_pool(root, clock, grace_s=1.0)
    x = item(1, 5000)
    clock.advance(1.5)  # past the new G, not the old one
    pool.heartbeat()  # the lease (6 s) is renewed only by hand here
    assert pool.store([x])[1] is False
    clock.advance(1.6)
    pool.heartbeat()
    assert pool.store([x])[1] is True
    pool.delete([x[0]])
    clock.advance(1.5)
    pool.heartbeat()
    assert pool.quarantined_bytes > 0
    clock.advance(1.6)
    pool.heartbeat()
    _check_partition(pool)
    assert pool.quarantined_bytes == 0
    pool.close()


def test_a_lowered_lease_waits_out_the_old_owners_lease(root, clock):
    """I5 across a restart: the old owner wrote until its own lease / 2."""
    crash_child(
        root, "pool = make_pool(root, lease_s=12.0)\npool.store([item(1, 5000)])\n"
    )
    pool = make_pool(root, clock, wait=False, lease_s=6.0)
    assert pool.takeover_wait_s() > 6.0
    clock.advance(3.5)  # past the new lease / 2
    pool.heartbeat()
    assert pool.recovering
    clock.advance(pool.takeover_wait_s() - 3.5)
    pool.heartbeat()
    assert not pool.recovering and pool.lookup(item(1, 5000)[0]) is not None
    pool.close()


def test_two_torn_super_copies_fence_the_owner(root, clock):
    pool = make_pool(root, clock)
    path = os.path.join(root, "pools", "a", "super")
    with open(path, "r+b") as f:
        f.write(b"\x00" * (2 * BLOCK))
    pool.heartbeat()
    assert pool.fenced and "no valid super copy" in pool.fenced
    pool.close()
