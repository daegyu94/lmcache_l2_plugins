# SPDX-License-Identifier: Apache-2.0
"""The qualification check, run by several local clients on one mount."""

# Standard
import argparse
import json
import subprocess
import sys
import threading
import time

# First Party
from lmcache_l2_plugins.posix_dfs import qualify


def _start(d, node, nodes, *extra):
    cmd = [sys.executable, "-m", "lmcache_l2_plugins.posix_dfs.qualify"]
    cmd += ["--dir", str(d), "--node", node, "--nodes", str(nodes), *extra]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def _args(d, node, nodes=2, seconds=1.0, grace_s=5.0, wait_s=10.0):
    return argparse.Namespace(
        dir=str(d),
        node=node,
        nodes=nodes,
        seconds=seconds,
        interval_ms=20.0,
        grace_s=grace_s,
        wait_s=wait_s,
    )


def _run_threads(d, names, **kw):
    """Run one client per name in threads of this process; their reports.

    fcntl locks of one process never conflict, so callers that expect a pass
    patch ``lock_visible``.
    """
    reps = {}
    threads = [
        threading.Thread(
            target=lambda n=n: reps.update(
                {n: qualify.run(_args(d, n, len(names), **kw))}
            )
        )
        for n in names
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    return reps


def test_three_local_clients_pass(tmp_path):
    procs = [_start(tmp_path, n, 3, "--seconds", "1.5") for n in "abc"]
    for p in procs:
        out, err = p.communicate(timeout=60)
        rep = json.loads(out)
        assert p.returncode == 0, (out, err)
        assert rep["pass"] and rep["rounds"] > 5
        assert len(rep["peers"]) == 2
        for s in rep["peers"].values():
            assert s["lock"] is True and s["rounds"] > 5
            assert s["rtt_max_s"] < rep["bound_s"]


def test_a_rerun_in_the_same_directory_passes(tmp_path, monkeypatch):
    monkeypatch.setattr(qualify, "lock_visible", lambda fd: True)
    for _ in range(2):
        reps = _run_threads(tmp_path, "ab")
        assert all(r["pass"] for r in reps.values()), reps


def test_files_of_an_earlier_run_never_count_as_echoes(tmp_path):
    _run_threads(tmp_path, "ab")
    # Only a runs now; b's file of the first run echoes a's old nonce.
    rep = qualify.run(_args(tmp_path, "a", wait_s=1.0))
    assert not rep["pass"] and "never echoed" in rep["error"]


def test_a_missing_client_fails(tmp_path, capsys):
    argv = ["--dir", str(tmp_path), "--node", "a", "--nodes", "2", "--wait-s", "0.2"]
    assert qualify.main(argv) == 1
    rep = json.loads(capsys.readouterr().out)
    assert not rep["pass"] and "found 0 of 1" in rep["error"]


def test_a_lock_other_clients_cannot_see_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(qualify, "lock_visible", lambda fd: False)
    reps = _run_threads(tmp_path, "ab")
    for r in reps.values():
        assert not r["pass"] and all(s["lock"] is False for s in r["peers"].values())


def test_an_append_that_stays_invisible_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(qualify, "_appended", lambda fd, nonce, k: False)
    reps = _run_threads(tmp_path, "ab")
    for r in reps.values():
        assert not r["pass"]
        assert all(s["append_lag_s"] >= r["bound_s"] for s in r["peers"].values())


def _lagging_beats(monkeypatch, delay_s):
    """Held fds see block 0 as it was ``delay_s`` ago."""
    monkeypatch.setattr(qualify, "lock_visible", lambda fd: True)
    real = qualify._beat
    history = {}
    lock = threading.Lock()

    def lagging(fd):
        now = time.monotonic()
        beat = real(fd)
        with lock:
            h = history.setdefault(fd, [])
            h.append((now, beat))
            old = [b for t, b in h if t <= now - delay_s]
        return old[-1] if old else None

    monkeypatch.setattr(qualify, "_beat", lagging)


def test_an_overwrite_seen_late_fails(tmp_path, monkeypatch):
    _lagging_beats(monkeypatch, 0.3)
    reps = _run_threads(tmp_path, "ab", seconds=2.0, grace_s=1.0)  # bound 0.1 s
    for r in reps.values():
        assert not r["pass"]
        assert all(s["rtt_max_s"] >= 0.6 for s in r["peers"].values())


def test_an_overwrite_seen_late_within_the_bound_passes(tmp_path, monkeypatch):
    _lagging_beats(monkeypatch, 0.1)
    reps = _run_threads(tmp_path, "ab", seconds=2.0, grace_s=5.0)  # bound 0.5 s
    for r in reps.values():
        assert r["pass"], r
        assert all(0.2 <= s["rtt_max_s"] < 0.5 for s in r["peers"].values())
