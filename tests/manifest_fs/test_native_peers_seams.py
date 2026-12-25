# SPDX-License-Identifier: Apache-2.0
"""Native ports of the ``test_peers.py`` tests that patched the Python engine.

Each test here is the ``test_peers.py`` test of the same name with its fault
injected through the native I/O hook (``io_plan``) instead of a patched
Python function; the scenario and every assertion are the original's. The
map is in ``engines.PYTHON_ONLY``.
"""

# Standard
import errno
import os
import shutil
import threading
import time

# Third Party
from engines import native_threads, peers_mod, pool_mod
from manifest_fs_helpers import (
    QUARTER,
    SEG,
    crash_child,
    item,
    read_super_of,
    seg_path,
)
from native_seams import SEG as SEG_FILE
from test_peers import (
    HANG_S,
    WAIT_S,
    _fds_on,
    _open_fds,
    _owner,
    _read,
    _rotate,
    _settle,
    _wait_until,
)
import diskfmt as fmt
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import native


def PeerSet(*args, **kw):  # noqa: N802 - the class the original tests use
    return native.PeerSet(*args, **kw)


def _reader(root, pool_id="r", **kw):
    return PeerSet(root, pool_id, 1.0, start=False, **kw)


def _refresh_threads():
    return native_threads(lambda n: n.startswith("manifest-fs-refresh-"))


def _super_of(root, pool_id):
    return os.path.realpath(os.path.join(root, "pools", pool_id, "super"))


def _named(prefix):
    return lambda: threading.current_thread().name.startswith(prefix)


def test_new_pool_dirs_are_discovered_every_discover_ticks(root, io_plan):
    """The pools directory is listed on the first tick and every
    DISCOVER_TICKS ticks after, not on every tick."""
    a = _owner(root, "a")
    pools = os.path.realpath(os.path.join(root, "pools"))

    def listings():
        return [c for c in io_plan.ops("listdir") if os.path.realpath(c[1]) == pools]

    peers = _reader(root)
    peers.tick()
    assert peers.status()["peers"] == 1 and len(listings()) == 1
    b = _owner(root, "b")
    y = item(2, 9000)
    b.store([y])
    for _ in range(peers_mod.DISCOVER_TICKS - 1):
        peers.tick()
    assert peers.status()["peers"] == 1 and len(listings()) == 1
    peers.tick()  # tick DISCOVER_TICKS: listed again
    _settle(peers)
    assert peers.status()["peers"] == 2 and len(listings()) == 2
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()
    b.close()


@pytest.mark.parametrize("torn", [False, True])
def test_put_visible_before_its_data_is_a_miss_then_a_hit(root, io_plan, torn):
    """Data is not synced before its PUT, so a peer can read the PUT while
    the range still holds zeros, or (``torn``) only its first block landed
    (write-behind on the owner's client); that read is a miss, never wrong
    bytes, and once the write lands the same entry is a hit."""
    a = _owner(root, "a")
    peers = _reader(root)
    # The data stays in the owner's client cache: the write reports success.
    held = io_plan.call("pwrite", SEG_FILE, lambda *_: ("skip",), times=None)
    x = item(2, 9000)
    assert a.store([x])[1]
    io_plan.remove(held)
    _settle(peers)
    assert peers.lookup(x[0])
    ((_, path, off, n),) = io_plan.ops("pwrite", SEG_FILE)
    buf = fmt.aligned_buffer(n)
    buf[: x[2].nbytes] = bytes(x[2])  # the object, zero-padded to its blocks
    fd = fmt.open_file(path, os.O_RDWR)
    try:
        if torn:  # the first block lands, the rest of the payload does not
            fmt.pwrite_full(fd, [memoryview(buf)[: fmt.BLOCK]], off, fmt.BLOCK)
        reason, got = _read(peers, x)
        assert reason == "crc" and got != bytes(x[2])
        fmt.pwrite_full(fd, [buf], off, n)  # the writeback lands
    finally:
        os.close(fd)
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_a_rebuild_applies_a_log_of_many_blocks_one_block_at_a_time(root, io_plan):
    owner = _owner(root, "a")
    items = [item(i, 100) for i in range(300)]
    for i in range(0, 300, 30):
        owner.store(items[i : i + 30])
    owner.delete([items[0][0]])
    mark = len(io_plan.calls)
    peers = _reader(root)
    try:
        _settle(peers)
        batches = [
            int(c[1].split(":", 1)[1])
            for c in io_plan.calls[mark:]
            if c[0] == "point" and c[1].startswith("log_block:")
        ]
        # Never the whole log at once: each call is one 4 KiB block.
        assert sum(1 for n in batches if n) > 5 and max(batches) < 60
        assert peers.status()["peer_entries"] == 299
        assert not peers.lookup(items[0][0])
        assert all(peers.lookup(it[0]) for it in items[1:])
        assert _read(peers, items[1]) == (None, bytes(items[1][2]))
    finally:
        peers.close()
        owner.close()


def test_one_broken_peer_does_not_stall_the_others(root, io_plan):
    """An unexpected error refreshing one peer fails that peer only."""
    bad, good = _owner(root, "bad"), _owner(root, "good")
    peers = _reader(root)
    x = item(1, 9000)
    good.store([x])
    broken = io_plan.call(  # an engine bug
        "pread",
        _super_of(root, "bad"),
        lambda *_: ("panic", "malformed peer"),
        times=None,
    )
    for _ in range(3):
        _settle(peers)
    assert _read(peers, x) == (None, bytes(x[2]))
    assert peers.status()["peers_failed"] == ["bad"]
    io_plan.remove(broken)
    peers.close()
    bad.close()
    good.close()


def test_blocked_peer_does_not_stall_the_others(root, io_plan):
    """A refresh that never returns (a partitioned owner's caps, a hung mount)
    leaves the other peers refreshing; the blocked peer keeps serving its last
    index (its segments are immutable), and close() neither waits for it nor
    leaks its thread or fds."""
    blk, good = _owner(root, "blk"), _owner(root, "good")
    x, y = item(1, 9000), item(2, 9000)
    good.store([x])
    blk.store([y])
    fds = _open_fds()
    peers = _reader(root)
    _settle(peers)
    hang = io_plan.block("pread", _super_of(root, "blk"), times=None)
    release = hang.release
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


def test_blocked_first_open_does_not_stall_the_others(root, io_plan):
    """A first open of one peer's super that hangs (a reader starting while
    that owner is partitioned) blocks only that peer: other pools are still
    discovered and read, and close() returns."""
    blk, good = _owner(root, "blk"), _owner(root, "good")
    x = item(1, 9000)
    good.store([x])
    blk_super = _super_of(root, "blk")
    hang = io_plan.block("open", lambda p: os.path.realpath(p) == blk_super, times=None)
    release = hang.release
    blk.close()  # stopped, or another client: only the reader's open hangs
    fds = _open_fds()
    peers = _reader(root)
    peers.tick()
    late = _owner(root, "late")  # appears while blk's open hangs
    y = item(2, 9000)
    late.store([y])
    for _ in range(peers_mod.DISCOVER_TICKS + 1):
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


def _hold_reads(plan, path_match, prefix, release, entered):
    """Hold peer data reads made by Python threads named ``prefix*``."""

    def hold(*_):
        entered.release()
        release.wait(HANG_S)
        return None

    return plan.call("pread", path_match, hold, when=_named(prefix), times=None)


def test_blocked_peer_reads_are_capped(root, io_plan):
    """One peer may have at most max_reads - 1 reads in flight, of any age,
    so a peer that hangs leaves a thread for the others: past the cap its
    loads miss as busy after the slot wait, and a healthy peer still reads."""
    blk, good = _owner(root, "blk"), _owner(root, "good")
    x, y = item(1, 9000), item(2, 9000)
    good.store([x])
    blk.store([y])
    peers = PeerSet(root, "r", 0.05, start=False, max_reads=4, busy_wait_s=0.2)
    _settle(peers)
    release = threading.Event()
    entered = threading.Semaphore(0)
    _hold_reads(io_plan, "/pools/blk/seg.", "hang", release, entered)
    results = []
    hung = []
    for i in range(3):
        hung.append(
            threading.Thread(
                target=lambda: results.append(_read(peers, y)), name="hang-%d" % i
            )
        )
        hung[-1].start()
        assert entered.acquire(timeout=WAIT_S)
    t0 = time.monotonic()
    assert _read(peers, y)[0] == "busy"  # 3 in flight on blk: the cap
    assert 0.2 <= time.monotonic() - t0 < WAIT_S  # after the slot wait, bounded
    time.sleep(0.1)  # longer than refresh_s: still only blk's cap applies
    t0 = time.monotonic()
    assert _read(peers, y)[0] == "busy"
    assert time.monotonic() - t0 < 0.1  # stalled: no wait per further key
    assert _read(peers, x) == (None, bytes(x[2]))  # a healthy peer reads
    release.set()
    for t in hung:
        t.join()
    assert results == [(None, bytes(y[2]))] * 3
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    blk.close()
    good.close()


def test_reads_of_a_stalled_peer_do_not_hold_stores_back(root, io_plan):
    """Reads that hang on one peer's files leave the load-first gate once the
    peer counts as stalled, and the ones left count again when one returns."""
    a = _owner(root, "a")
    x = item(1, 9000)
    a.store([x])
    gate = native.module().LoadFirst(8, 2)
    peers = PeerSet(root, "r", 0.05, start=False, busy_wait_s=0.2, gate=gate)
    _settle(peers)
    entered = threading.Semaphore(0)
    releases = [threading.Event() for _ in range(3)]
    for i, release in enumerate(releases):
        _hold_reads(io_plan, "/pools/a/seg.", "hang-%d" % i, release, entered)
    hung = [
        threading.Thread(target=lambda: _read(peers, x), name="hang-%d" % i)
        for i in range(3)
    ]
    for t in hung:
        t.start()
        assert entered.acquire(timeout=WAIT_S)
    assert gate.counts() == (3, 0)
    assert _read(peers, x)[0] == "busy"  # stalled from now on
    assert gate.counts() == (0, 0)
    assert _read(peers, x)[0] == "busy"
    assert gate.counts() == (0, 0)
    for i, left in enumerate((2, 1, 0)):
        releases[i].set()
        hung[i].join()
        assert gate.counts() == (left, 0)
    assert _read(peers, x) == (None, bytes(x[2]))
    assert gate.counts() == (0, 0)
    peers.close()
    a.close()


def test_reads_past_the_cap_of_a_healthy_peer_wait_for_a_slot(root, io_plan):
    """More concurrent loads of one healthy peer than its slots: the extra
    read waits for a slot and hits instead of missing as busy."""
    a = _owner(root, "a")
    x = item(1, 9000)
    a.store([x])
    peers = PeerSet(root, "r", 0.05, start=False, max_reads=4, busy_wait_s=WAIT_S)
    _settle(peers)
    gate = threading.Event()
    entered = threading.Semaphore(0)
    _hold_reads(io_plan, "/pools/a/seg.", "slow", gate, entered)
    results = []
    slow_threads = [
        threading.Thread(
            target=lambda: results.append(_read(peers, x)), name="slow-%d" % i
        )
        for i in range(3)
    ]
    for th in slow_threads:
        th.start()
        assert entered.acquire(timeout=WAIT_S)
    extra = []
    th4 = threading.Thread(target=lambda: extra.append(_read(peers, x)))
    th4.start()
    time.sleep(0.2)
    assert not extra  # at the cap: waiting, not refused
    gate.set()
    for th in slow_threads + [th4]:
        th.join(WAIT_S)
    assert results == [(None, bytes(x[2]))] * 3
    assert extra == [(None, bytes(x[2]))]
    peers.close()
    a.close()


def test_a_segment_dropped_while_its_file_opens_is_not_kept_open(root, io_plan):
    """A peer read opens a segment while the refresh applies its DROP: the
    new fd is closed (it would pin the unlinked file) and the read misses."""
    a = _owner(root, "a")
    peers = _reader(root)
    first = [item(i, QUARTER) for i in range(4)]
    a.store(first)
    seg1 = fmt.seg_name(a.lookup(first[0][0]).seg)
    _settle(peers)

    def drop_meanwhile():
        for i in range(4, 13):  # the owner drops seg1 ...
            a.store([item(i, QUARTER)])
        _settle(peers)  # ... and this reader applies the DROP

    rule = io_plan.then("open", "/pools/a/" + seg1, drop_meanwhile)
    assert _read(peers, first[0])[0] == "errno"
    io_plan.remove(rule)
    assert _fds_on(seg1) == []
    assert _read(peers, first[0])[0] == "absent"
    peers.close()
    a.close()


def test_recreated_pool_is_read_after_an_estale_reopen(root, io_plan):
    """A recreated pool restarts at epoch 1, seq 1: a reopen after ESTALE (an
    NFS client's view of the replaced files) must not compare it with the old
    pool's epoch and seq."""
    a = _owner(root, "a")
    for _ in range(4):
        a.close()
        a = _owner(root, "a")  # the old pool's epoch and seq are ahead
    peers = _reader(root)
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
    rule = io_plan.fail(
        "pread", "/pools/a/super", errno.ESTALE, msg="stale file handle"
    )
    for _ in range(5):
        _settle(peers)
    assert rule.hits and _read(peers, y) == (None, bytes(y[2]))
    peers.close()


def test_a_failing_close_of_one_peer_fd_still_closes_the_others(root, io_plan):
    a = _owner(root, "a", capacity_bytes=4 * SEG, streams=2)
    x, y = item(1, 9000), item(2, 9000)
    a.store([x])
    a.store([y])  # round-robin: another segment
    assert a.lookup(x[0]).seg != a.lookup(y[0]).seg
    a.close()
    peers = _reader(root)
    _settle(peers)
    assert _read(peers, x)[0] is None and _read(peers, y)[0] is None
    pdir = os.path.realpath(os.path.join(root, "pools", "a"))
    assert len(_fds_on(pdir + "/seg.")) == 2
    # Closes, then raises EIO once (Linux frees the fd even then).
    rule = io_plan.after("close", "/seg.", errno.EIO, msg="x")
    peers.close()
    io_plan.remove(rule)
    assert rule.hits and _fds_on(pdir + "/") == []


def test_a_rebuild_whose_old_log_fails_to_close_follows_the_new_log(
    root, monkeypatch, io_plan
):
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # small logs: _rotate
    a = _owner(root, "a")
    peers = _reader(root)
    x = item(1, 9000)
    a.store([x])
    _settle(peers)
    old = read_super_of(root).log_name
    _rotate(a, root)
    rule = io_plan.after("close", "/" + old, errno.EIO, msg="x")
    _settle(peers)  # rebuilds from the new log, then closes the old fd
    assert rule.hits
    io_plan.remove(rule)
    for i in range(3):  # the peer still tails the new log
        y = item(10 + i, 9000)
        a.store([y])
        _settle(peers)
        assert _read(peers, y) == (None, bytes(y[2]))
    assert _read(peers, x) == (None, bytes(x[2]))
    peers.close()
    a.close()


def test_a_miss_storm_refreshes_each_peer_once_per_interval(root, io_plan):
    """Nudge passes closer than nudge_s apart kick nothing."""
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 30.0, start=False, nudge_s=0.05)
    _settle(peers)
    mark = len(io_plan.calls)
    t0 = time.monotonic()
    while time.monotonic() - t0 < 0.5:
        peers._nudge_pass()
        time.sleep(0.001)
    kicked = [
        c[1]
        for c in io_plan.calls[mark:]
        if c[0] == "point" and c[1].startswith("kick:")
    ]
    assert 1 <= len(kicked) <= 0.5 / 0.05 + 2
    peers.close()
    a.close()


def test_a_nudge_tails_the_log_and_leaves_super_to_the_tick(root, monkeypatch, io_plan):
    """A nudge reads only the followed log; the next tick finds a new log."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 4)
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 30.0, start=False, nudge_s=0.001)
    _settle(peers)

    def nudged(it):
        time.sleep(0.002)
        mark = len(io_plan.calls)
        peers._nudge_pass()
        _wait_until(lambda: peers.status()["peers_refreshing"] == 0)
        return peers.lookup(it[0]), [
            os.path.basename(c[1])[:5] for c in io_plan.calls[mark:] if c[0] == "pread"
        ]

    x, y = item(2, 9000), item(3, 9000)
    a.store([x])
    found, reads = nudged(x)
    assert found and "super" not in reads
    _rotate(a, root)
    a.store([y])
    assert not nudged(y)[0]
    peers.tick()
    assert peers.lookup(y[0])
    peers.close()
    a.close()


def test_a_new_log_that_did_not_read_is_retried_by_the_next_nudge(
    root, monkeypatch, io_plan
):
    """The tick's request to read super lasts until a refresh followed it: a
    nudge after a failed read of the new log does not go back to the old one."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 4)
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 30.0, start=False, nudge_s=0.001)
    _settle(peers)
    _rotate(a, root)
    y = item(3, 9000)
    a.store([y])
    new_log = read_super_of(root, "a").log_name
    io_plan.fail("pread", "/pools/a/" + new_log)
    peers.tick()
    assert not peers.lookup(y[0])
    time.sleep(0.002)
    peers._nudge_pass()
    _wait_until(lambda: peers.status()["peers_refreshing"] == 0)
    assert peers.lookup(y[0])
    peers.close()
    a.close()


def test_a_refresh_thread_that_cannot_start_leaves_the_peer_idle(root, io_plan):
    """No thread left: the kick fails, the peer stays idle (not stuck as
    refreshing) and a later kick starts it."""
    a = _owner(root, "a")
    a.store([item(1, 9000)])
    peers = PeerSet(root, "r", 30.0, start=False)
    peers.tick()  # discovers; the first kick may already start a thread
    _wait_until(lambda: not peers.status()["peers_refreshing"])
    peer = peers._snapshot()[0]
    peer.forget_worker()
    no_thread = io_plan.fail(
        "thread_start",
        "manifest-fs-refresh-",
        errno.EAGAIN,
        msg="no thread",
        times=None,
    )
    assert not peers._kick(peer)
    assert peer.is_idle() and not peer.has_worker()
    io_plan.remove(no_thread)
    assert peers._kick(peer)
    _wait_until(lambda: peer.is_idle())
    peers.close()
    a.close()


def test_a_discovery_thread_that_cannot_start_is_retried_later(root, io_plan):
    """No thread left for the pools listing: the known peers still refresh and
    the listing is tried again when it is next due, not in a busy loop."""
    a = _owner(root, "a")
    peers = PeerSet(root, "r", 0.02, start=False)
    peers.tick()
    no_thread = io_plan.fail(
        "thread_start", "manifest-fs-discover", errno.EAGAIN, times=None
    )
    x = item(1, 9000)
    a.store([x])
    for _ in range(2 * peers_mod.DISCOVER_TICKS):
        peers.tick()
    assert no_thread.hits == 2
    _wait_until(lambda: peers.lookup(x[0]))
    io_plan.remove(no_thread)
    b = _owner(root, "b")
    for _ in range(peers_mod.DISCOVER_TICKS):
        peers.tick()
    _wait_until(lambda: peers.status()["peers"] == 2)
    peers.close()
    a.close()
    b.close()


def test_a_failing_tick_keeps_the_refresh_period(root, io_plan):
    """A tick that dies is not due again at once: the refresh loop must not
    spin, with an error logged each time."""
    a = _owner(root, "a")
    broken = io_plan.call("point", "kick:", lambda *_: ("panic", "bug"), times=None)
    peers = PeerSet(root, "r", 0.05, start=True)
    _wait_until(lambda: broken.hits)
    before = broken.hits
    time.sleep(0.5)
    assert broken.hits - before <= 0.5 / 0.05 + 1
    peers.close()
    a.close()


def test_a_removed_pool_is_forgotten_and_frees_its_slot(root, monkeypatch, io_plan):
    """An operator removed a pool directory: after two successful listings
    without it the reader drops its keys and fds and indexes a pool that had
    no slot. A failed listing, or a directory whose absence cannot be
    confirmed, does not count as removed."""
    monkeypatch.setattr(peers_mod, "MAX_PEERS", 2)
    monkeypatch.setattr(peers_mod, "DISCOVER_TICKS", 1)
    pools = {p: _owner(root, p) for p in ("a", "b", "c", "d")}
    its = {p: item(i, 9000) for i, p in enumerate(pools, 1)}
    for p, pool in pools.items():
        pool.store([its[p]])
    fds = _open_fds()
    peers = _reader(root)
    _settle(peers)
    assert _read(peers, its["a"])[0] is None
    st = peers.status()
    assert (st["peers"], st["peers_not_indexed"]) == (2, 2)

    failing = io_plan.fail("listdir", "/pools", errno.EIO, times=None)
    for _ in range(3):
        _settle(peers)
    assert failing.hits and peers.lookup(its["a"][0])
    io_plan.remove(failing)

    for p in ("a", "d"):
        shutil.rmtree(os.path.join(root, "pools", p))
    unsure = io_plan.fail("stat", "/pools/", errno.EACCES, times=None)
    for _ in range(3):
        _settle(peers)
    assert unsure.hits and peers.lookup(its["a"][0])
    io_plan.remove(unsure)

    _settle(peers)
    st = peers.status()
    assert (st["peers"], st["peers_not_indexed"]) == (2, 0)
    assert not peers.lookup(its["a"][0]) and _read(peers, its["a"])[0] == "absent"
    for p in ("b", "c"):
        assert _read(peers, its[p]) == (None, bytes(its[p][2]))
    peers.close()
    _wait_until(lambda: not _refresh_threads())
    assert _open_fds() == fds
    for pool in pools.values():
        pool.close()


def test_a_missing_super_is_looked_up_again_after_listing_its_dir(root, io_plan):
    """A super not found on open is retried once after listing its pool
    directory (which refreshes an NFS client's cached absence)."""
    os.makedirs(os.path.join(root, "pools", "b"))
    reader = PeerSet(root, "a", 0.05, start=False)
    reader.tick()
    listed = [c[1] for c in io_plan.ops("listdir")]
    assert os.path.join(root, "pools", "b") in listed
    reader.close()


# ----------------------------------------------------------------------
# Tests the map first listed as kept, whose faults were Python patches
# (``fmt.open_file``, ``os.listdir``) the Rust engine never calls. Each port
# injects the same fault through the Rust engine's hook.
# ----------------------------------------------------------------------


@pytest.mark.parametrize("broken", ["a-open", "b-open", "a-corrupt"])
def test_a_peer_read_that_fails_falls_back_to_another(root, io_plan, broken):
    """A segment that cannot be opened, or a copy that fails validation, in
    one peer is a miss there; the read goes on to the next peer listing it."""
    a, b = _owner(root, "a"), _owner(root, "b")
    x = item(1, 9000)
    a.store([x])
    b.store([x])
    peers = _reader(root)
    try:
        _settle(peers)
        pid, how = broken.split("-")
        rule = None
        if how == "open":
            bad = os.path.join(root, "pools", pid, "seg.")
            rule = io_plan.fail("open", lambda p: p.startswith(bad), times=None)
        else:
            e = a.lookup(x[0])
            with open(seg_path(a, e), "r+b") as f:
                f.seek(e.off + 10)
                f.write(b"\x99")
        assert _read(peers, x) == (None, bytes(x[2]))
        if pid == "a" and rule is not None:  # the first peer's open was refused
            assert rule.hits
    finally:
        peers.close()
        a.close()
        b.close()


def test_blocked_pool_listing_does_not_stall_the_peers(root, io_plan):
    """A listing of the pools directory that never returns (a partitioned
    client's caps or tokens on the shared directory) delays only discovery:
    every known peer keeps refreshing, ticks keep their period, and close()
    returns."""
    a, b = _owner(root, "a"), _owner(root, "b")
    a.store([item(1, 9000)])
    b.store([item(2, 9000)])
    peers = _reader(root)
    _settle(peers)
    pools = os.path.realpath(os.path.join(root, "pools"))
    rule = io_plan.block("listdir", lambda p: os.path.realpath(p) == pools, times=None)
    for i in range(2 * peers_mod.DISCOVER_TICKS):
        xa, xb = item(10 + i, 9000), item(40 + i, 9000)
        a.store([xa])
        b.store([xb])
        t0 = time.monotonic()
        peers.tick()
        # One refresh_s (1 s) for the blocked listing, once; then none.
        # The bound only tells that wait apart from the HANG_S block.
        assert time.monotonic() - t0 < WAIT_S / 4
        assert _read(peers, xa) == (None, bytes(xa[2]))
        assert _read(peers, xb) == (None, bytes(xb[2]))
    assert rule.entered.is_set()  # a listing was held
    t0 = time.monotonic()
    peers.close()
    assert time.monotonic() - t0 < WAIT_S / 4
    rule.release.set()
    a.close()
    b.close()
