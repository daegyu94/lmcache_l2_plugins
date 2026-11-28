# SPDX-License-Identifier: Apache-2.0
"""Crash recovery: kill -9 mid-store, every ordering step, power loss (I4, I7, I8)."""

# Standard
import os
import signal
import subprocess
import sys

# Third Party
from posix_dfs_helpers import (
    HERE,
    FakeClock,
    crash_child,
    item,
    make_pool,
    power_loss,
    power_loss_child,
    read_back,
    read_journal,
    size_of,
)
import pytest


def _partition_ok(pool) -> None:
    ex = pool.extents()
    spans = sorted(s for state in ex.values() for s in state)
    for (f1, o1, n1), (f2, o2, _) in zip(spans, spans[1:], strict=False):
        assert f1 != f2 or o1 + n1 <= o2
    assert sum(n for _, _, n in spans) == pool.capacity_bytes


CHILD = """
import os, sys
sys.path.insert(0, %r)
from posix_dfs_helpers import FakeClock, item, make_pool
clock = FakeClock()
pool = make_pool(%r, clock, capacity_bytes=32 << 20)
clock.advance(2)  # past the takeover quarantine (G = 1 s)
pool.heartbeat()
i = 0
while True:
    if pool.store([item(i, 1000 + (i * 7919) %% 200_000)])[1]:
        print("put", i, flush=True)
    if i %% 5 == 4:
        for k, _, _ in pool.delete([item(i - 3, 1)[0]]):
            print("del", i - 3, flush=True)
    i += 1
"""


def test_kill_9_mid_store_recovers_a_prefix(root, clock):
    """I8: every acknowledged store survives, every acknowledged delete stays
    deleted, and everything recovered loads byte-exact."""
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    proc = subprocess.Popen(
        [sys.executable, "-c", CHILD % (HERE, root)],
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    )
    acked_put, acked_del = set(), set()
    assert proc.stdout is not None
    for line in proc.stdout:
        op, i = line.split()
        (acked_put if op == "put" else acked_del).add(int(i))
        if len(acked_put) >= 60:
            proc.send_signal(signal.SIGKILL)
            break
    proc.wait()
    for line in proc.stdout:  # acknowledged before the kill landed
        op, i = line.split()
        (acked_put if op == "put" else acked_del).add(int(i))
    pool = make_pool(root, clock, capacity_bytes=32 << 20)
    recovered = {k for k, _, _ in pool.live()}
    # A delete issued just before the kill may be durable but unacknowledged.
    tried_del = {j - 3 for j in range(max(acked_put) + 2) if j % 5 == 4}
    must = {item(i, 1)[0] for i in acked_put - tried_del}
    may = {item(i, 1)[0] for i in range(max(acked_put) + 2)} - {
        item(i, 1)[0] for i in acked_del
    }
    names = {item(i, 1)[0]: i for i in range(max(acked_put) + 50)}
    assert must <= recovered, sorted(names.get(k) for k in must - recovered)
    assert recovered <= may, (
        sorted(names.get(k) for k in recovered - may),
        sorted(acked_del),
    )
    for i in range(max(acked_put) + 2):
        it = item(i, 1000 + (i * 7919) % 200_000)
        if it[0] in recovered:
            assert read_back(pool, it) == (None, bytes(it[2]))
    _partition_ok(pool)
    pool.close()


@pytest.mark.parametrize(
    "point, action, b_survives",
    [
        ("store.after_data", "store", False),
        ("store.after_put", "store", True),
        ("rotate.created", "rotate", True),
        ("rotate.log_written", "rotate", True),
        ("rotate.super_switched", "rotate", True),
        ("start.epoch_written", "restart", True),
        ("rotate.created", "restart", True),
        ("rotate.log_written", "restart", True),
        ("rotate.super_switched", "restart", True),
    ],
)
def test_crash_at_each_ordering_step(root, clock, point, action, b_survives):
    """I4, I8: a crash at any step leaves the old or the new state, never a mix."""
    crash_child(
        root,
        """
        clock = FakeClock()
        pool = make_pool(root, clock)
        pool.store([item(1, 9000)])
        if %(action)r != "store":
            pool.store([item(2, 7000)])
        def die(p):
            if p == %(point)r:
                os._exit(9)
        if %(action)r == "restart":
            pool.close()
            pool_mod.fault_hook = die
            make_pool(root, clock)
        pool_mod.fault_hook = die
        if %(action)r == "store":
            pool.store([item(2, 7000)])
        else:
            pool.rotate()
        """
        % {"point": point, "action": action},
    )
    pool = make_pool(root, clock)
    a, b = item(1, 9000), item(2, 7000)
    assert read_back(pool, a) == (None, bytes(a[2]))
    assert (read_back(pool, b)[0] is None) is b_survives
    _partition_ok(pool)
    # Orphan logs of the crashed incarnation go away G after the new super.
    clock.advance(pool.grace_s + 0.01)
    pool.heartbeat()
    logs = [n for n in os.listdir(pool.dir) if n.startswith("log.")]
    assert logs == [pool.status()["log_name"]]
    pool.close()


def test_put_whose_data_never_landed_is_dropped_on_first_load(root, clock):
    """I1, I4: data is not synced before its PUT, so a crash can leave a PUT
    over an extent that still holds an older object; the recovered entry is a
    miss and is dropped on its first load, and its neighbours still load."""
    out = crash_child(
        root,
        """
        clock = FakeClock()
        pool = make_pool(root, clock)
        pool.store([item(1, 9000), item(3, 5000)])
        pool.delete([item(1, 1)[0]])
        clock.advance(pool.grace_s + 0.01)
        pool.heartbeat()  # item 1's extent is free again
        real = fmt.pwrite_full
        def drop_data(fd, bufs, off, n):
            if "/data." not in os.readlink("/proc/self/fd/%d" % fd):
                real(fd, bufs, off, n)
        fmt.pwrite_full = drop_data  # the writeback never happens
        assert pool.store([item(2, 9000)])[1]
        print(pool.lookup(item(1, 1)[0]) is None, flush=True)
        """,
    )
    assert out.split() == ["True"]
    pool = make_pool(root, clock)
    b, c = item(2, 9000), item(3, 5000)
    assert pool.lookup(b[0]) is not None  # the PUT survived
    reason, got = read_back(pool, b)
    assert reason == "generation" and got != bytes(b[2])  # item 1's old bytes
    assert pool.lookup(b[0]) is None  # dropped on the first load
    assert read_back(pool, c) == (None, bytes(c[2]))
    _partition_ok(pool)
    pool.close()


# --------------------------------------------------------------------------
# Simulated power loss: kill -9, then drop any subset of the unsynced writes
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "point, nth",
    [
        ("store.after_data", 50),
        ("store.after_put", 50),
        ("rotate.log_written", 2),
        ("rotate.super_switched", 2),
        ("never", 0),  # the child runs to the end and exits without close
    ],
)
def test_power_loss_may_lose_but_never_returns_wrong_bytes(root, tmp_path, point, nth):
    """I1, I4, I8: kill -9 at each ordering step, then drop any subset of the
    unsynced writes (sector granular, any order). Every load that succeeds
    returns exactly the bytes stored for its key, also after the recovered
    pool reuses space; with nothing dropped, every acknowledged store is
    recovered and loads."""
    journal = str(tmp_path / "journal")
    nops = 80
    acked, deleted = power_loss_child(root, journal, point, nth, nops)
    assert len(acked) > 20
    records = read_journal(journal)
    lost_total = 0
    for p_lose in (0.0, 0.3, 1.0):
        for seed in range(3 if p_lose else 1):
            dst = str(tmp_path / ("pl_%g_%d" % (p_lose, seed)))
            power_loss(records, root, dst, p_lose, seed)
            clock = FakeClock()
            pool = make_pool(dst, clock, capacity_bytes=4 << 20)
            ok, missed = set(), set()
            for i in range(nops):
                reason, got = read_back(pool, item(i, size_of(i)))
                if reason is None:
                    assert got == bytes(item(i, size_of(i))[2]), (p_lose, i)
                    ok.add(i)
                elif reason != "absent":
                    missed.add(i)
            if p_lose == 0.0:  # a plain kill -9 loses nothing that returned
                assert acked - deleted <= ok
                assert missed == set()
            lost_total += len((acked - deleted) - ok)
            # Reuse the recovered space (quarantine over), then reread all.
            clock.advance(pool.grace_s + 0.1)
            pool.heartbeat()
            for i in range(nops, nops + 40):
                pool.store([item(i, size_of(i))])
                if i % 2:
                    pool.delete([item(i - 1, 1)[0]])
                clock.advance(0.5)
                pool.heartbeat()
            for i in range(nops + 40):
                reason, got = read_back(pool, item(i, size_of(i)))
                if reason is None:
                    assert got == bytes(item(i, size_of(i))[2]), (p_lose, i)
            _partition_ok(pool)
            pool.close()
    assert lost_total > 0  # the simulation did drop published objects
