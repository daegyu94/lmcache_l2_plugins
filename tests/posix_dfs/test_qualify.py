# SPDX-License-Identifier: Apache-2.0
"""The qualification check, run by several local processes on one mount."""

# Standard
import json
import os
import subprocess
import sys

# First Party
from lmcache_l2_plugins.posix_dfs import qualify


def _start(d, node, nodes, *extra):
    cmd = [sys.executable, "-m", "lmcache_l2_plugins.posix_dfs.qualify"]
    cmd += ["--dir", str(d), "--node", node, "--nodes", str(nodes), *extra]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def test_three_local_clients_pass(tmp_path):
    procs = [_start(tmp_path, n, 3, "--seconds", "1.5") for n in "abc"]
    for p in procs:
        out, err = p.communicate(timeout=60)
        rep = json.loads(out)
        assert p.returncode == 0, (out, err)
        assert rep["pass"] and rep["rounds"] > 5
        assert len(rep["peers"]) == 2
        for s in rep["peers"].values():
            assert s["lock"] is True
            assert s["rtt_max_s"] < rep["bound_s"]


def test_a_missing_client_fails(tmp_path, capsys):
    argv = ["--dir", str(tmp_path), "--node", "a", "--nodes", "2", "--wait-s", "0.2"]
    assert qualify.main(argv) == 1
    rep = json.loads(capsys.readouterr().out)
    assert not rep["pass"] and "found 0 of 1" in rep["error"]


def test_an_echo_slower_than_the_bound_fails(tmp_path):
    # grace_s 0.1 makes the bound 10 ms, below two 20 ms polling intervals.
    procs = [_start(tmp_path, n, 2, "--seconds", "1", "--grace-s", "0.1") for n in "ab"]
    for p in procs:
        out, _ = p.communicate(timeout=60)
        rep = json.loads(out)
        assert p.returncode == 1 and not rep["pass"]
        assert all(s["rtt_max_s"] >= rep["bound_s"] for s in rep["peers"].values())
    assert sorted(os.listdir(tmp_path)) == ["a.log", "a.super", "b.log", "b.super"]
