# SPDX-License-Identifier: Apache-2.0
"""Following peers when files, fds or this pool's own log fail."""

# Standard
from dataclasses import replace
import errno
import logging
import os
import time

# Third Party
from manifest_fs_helpers import (
    QUARTER,
    SEG,
    item,
    read_super_of,
)
from native_seams import LOG, SUPER
from test_manifest_fs_adapter import Arena, key, lookup, make_adapter, store
from test_peers import _fds_on, _owner, _read, _reader, _settle, _write_super
import pytest

LOGGER = logging.getLogger("lmcache_l2_plugins.manifest_fs")


def _wait_hit(adapter, k):
    deadline = time.monotonic() + 30
    while not lookup(adapter, [k])[0]:
        assert time.monotonic() < deadline
        time.sleep(0.01)


@pytest.mark.parametrize("reuse", [False, True])
def test_a_hung_own_log_does_not_stop_peer_loads(root, io_plan, reuse):
    """A finished peer load may log this pool's hits: one at a time, or all peer
    threads end up waiting for the own log."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), object_reuse=reuse, refresh_ms=20)
    b = make_adapter(
        root,
        arena.desc(),
        pool_id="b",
        object_reuse=reuse,
        refresh_ms=20,
        io_threads=2,
    )
    rule = None
    try:
        assert store(a, [key(1)], [arena.obj((4, 256), fill=3.0)])
        _wait_hit(b, key(1))
        time.sleep(0.1)  # peer_lag_s
        rule = io_plan.block("pwrite", lambda p: "/pools/b/log." in p, times=None)
        done = []
        for _ in range(4):
            assert lookup(b, [key(1)]) == [True]
            tid = b.submit_load_task([key(1)], [arena.obj((4, 256))])
            end = time.monotonic() + 5
            r = None
            while r is None and time.monotonic() < end:
                r = b.query_load_result(tid)
                time.sleep(0.005)
            done.append(r is not None)
        assert done == [True] * 4
    finally:
        if rule is not None:
            rule.release.set()
            io_plan.rules.clear()
        a.close()
        b.close()


def test_a_failing_close_of_a_dropped_segment_closes_the_others(root, io_plan):
    """Fds left open would pin the space of unlinked segments."""
    a = _owner(root, "a", capacity_bytes=4 * SEG, streams=2)
    for i in range(1, 9):
        assert a.store([item(i, QUARTER)])[1]
    peers = _reader(root)
    _settle(peers)
    for i in range(1, 9):
        assert _read(peers, item(i, QUARTER))[0] is None
    pdir = os.path.realpath(os.path.join(root, "pools", "a"))
    held = len(_fds_on(pdir + "/seg."))
    assert held >= 2
    for i in range(20, 40):
        a.store([item(i, QUARTER)])  # drops every old segment
    rule = io_plan.after("close", "/seg.", errno.EIO, msg="x")
    _settle(peers)
    _settle(peers)
    assert rule.hits == 1
    assert [f for f in _fds_on(pdir + "/seg.") if "(deleted)" in _target(f)] == []
    peers.close()
    a.close()


def _target(fd):
    return os.readlink("/proc/self/fd/" + fd)


def test_a_moved_back_super_does_not_hide_the_followed_logs_new_records(root):
    """An older super is ignored; the log the reader already follows goes on."""
    a = _owner(root, "a")
    a.close()
    a = _owner(root, "a")
    peers = _reader(root)
    assert a.store([item(1, 9000)])[1]
    _settle(peers)
    sb = read_super_of(root)
    _write_super(root, "a", replace(sb, seq=sb.seq - 2))
    y = item(2, 9000)
    assert a.store([y])[1]
    for _ in range(3):
        _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()


@pytest.mark.parametrize("err", [errno.ESTALE, errno.ENOTCONN, errno.EIO])
def test_a_super_fd_that_went_bad_is_opened_again(root, io_plan, err):
    """The handle fails for good; a new open works."""
    a = _owner(root, "a")
    peers = _reader(root)
    _settle(peers)
    opened = len(io_plan.ops("open", SUPER))
    io_plan.fail(
        "pread",
        SUPER,
        err,
        times=None,
        when=lambda: (
            opened
            == sum(c[0] == "open" and c[1].endswith("/super") for c in io_plan.calls)
        ),
    )
    y = item(2, 9000)
    assert a.store([y])[1]
    for _ in range(4):
        _settle(peers)
    assert _read(peers, y) == (None, bytes(y[2]))
    peers.close()
    a.close()


def test_a_peer_log_that_cannot_be_opened_is_reported(
    root, io_plan, caplog, monkeypatch
):
    """Only a log that is gone (rotated) is no error."""
    monkeypatch.setattr(LOGGER, "propagate", True)  # LMCache turns it off
    a = _owner(root, "a")
    assert a.store([item(1, 9000)])[1]
    peers = _reader(root)
    io_plan.fail("open", LOG, errno.EACCES, times=None)
    for _ in range(3):
        _settle(peers)
    st = peers.status()
    assert st["peer_entries"] == 0
    assert "a" in st["peers_failed"] or "refresh of a failed" in caplog.text
    peers.close()
    a.close()
