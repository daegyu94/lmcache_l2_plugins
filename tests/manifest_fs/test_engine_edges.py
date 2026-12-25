# SPDX-License-Identifier: Apache-2.0
"""Threads that cannot start, panics, process exit and closed adapters."""

# Standard
import errno
import gc
import os
import subprocess
import sys
import textwrap
import weakref

# Third Party
from manifest_fs_helpers import HERE, QUARTER, item, make_pool
from native_seams import SEG as SEG_FILE
import pytest

FULL = 12


def child(root: str, body: str, timeout: float = 60) -> subprocess.CompletedProcess:
    code = (
        "import sys\nsys.path.insert(0, %r)\n"
        "from manifest_fs_helpers import *\nfrom engines import pool_mod\nroot = %r\n"
        % (HERE, root)
    ) + textwrap.dedent(body)
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    return subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
    )


def test_a_store_that_panicked_can_be_retried(root, io_plan):
    pool = make_pool(root)
    io_plan.call("pwrite", SEG_FILE, lambda *_: ("panic", "bug"), times=1)
    with pytest.raises(RuntimeError):
        pool.store([item(1, QUARTER)])
    assert pool.gate.counts() == (0, 0)
    assert pool.store([item(1, QUARTER)])[1]
    pool.close()


@pytest.mark.parametrize("refuse", [False, True])
def test_a_write_no_thread_could_run_leaves_its_range_free(root, io_plan, refuse):
    """object_reuse: a refused write never ran, so its range can be reused.
    ``refuse=False`` is the control: the same stores, none refused."""

    def capacity(p) -> int:
        for i in range(1000, 1000 + 2 * FULL):
            p.store([item(i, QUARTER)])
        return len(p.live())

    ref = make_pool(root, "ref", object_reuse=True)
    want = capacity(ref)
    ref.close()
    pool = make_pool(root, object_reuse=True)
    for i in range(FULL):
        assert pool.store([item(i, QUARTER)])[1]
    refused = io_plan.fail(
        "thread_start",
        "lmcache-manifest-fs-write",
        errno.EAGAIN,
        times=None if refuse else 0,
    )
    for i in range(3):
        two = [item(100 + 2 * i, QUARTER), item(101 + 2 * i, QUARTER)]
        assert pool.store(two)[1] is not refuse
    io_plan.remove(refused)
    assert capacity(pool) == want
    pool.close()


@pytest.mark.parametrize("closed", [False, True])
def test_exit_with_a_store_running_does_not_abort(root, closed):
    """The interpreter exits while a task thread still reports to Python."""
    out = child(
        root,
        """
        import threading, time
        from lmcache_l2_plugins.manifest_fs import native
        n = native.setup()
        pool = make_pool(root, capacity_bytes=64 * MiB)
        pool.on_stored = lambda k, s: None
        peers = native.PeerSet(root, "a", 0.2)
        eng = n.Engine(pool._n, peers._n, 4, 4)
        its = [item(i, 4096) for i in range(4000)]
        for it in its:
            eng.submit_store([it[1]], [it[2]], [7])
        print("queued", eng.running(), flush=True)
        if %r:
            eng.begin_close()
            print("stuck", eng.shutdown_and_wait(0.0), flush=True)
        """
        % closed,
    )
    print(out.returncode, out.stdout, out.stderr[-1500:])
    assert out.returncode == 0


def test_a_closed_adapter_is_freed(root):
    # Third Party
    from test_manifest_fs_adapter import Arena, make_adapter

    adapter = make_adapter(root, Arena().desc())
    adapter.close()
    ref = weakref.ref(adapter)
    del adapter
    gc.collect()
    assert ref() is None
