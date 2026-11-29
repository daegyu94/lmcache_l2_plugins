# SPDX-License-Identifier: Apache-2.0
"""Fleet scenarios for the posix_dfs FS matrix (driver, runs on the host).

usage: scen.py --fs NAME --counters nfs|gluster|ceph|none --scen probe,1,2,3,5,6,7,ops
Mounts: $LMC_MNT/n<i> (one client per netns, see nfs.sh / gluster.sh / ceph.sh).
Output: $LMC_LOGS/<fs>/<scenario>.json plus agent stderr logs.
"""

# Standard
import argparse
import json
import os
import queue
import shutil
import statistics
import subprocess
import threading
import time

# Third Party
from settings import HERE, LOGS
from settings import MNT as _MNT
from settings import PY, SIDE, SRV

MNT = _MNT + "/n%d"
ARGS = None


class Agent:
    def __init__(self, node: int, log: str) -> None:
        self.node = node
        self.err = open(log, "a")
        self.p = subprocess.Popen(
            [
                os.path.join(HERE, "nx.sh"),
                str(node),
                PY,
                "-u",
                os.path.join(HERE, "agent.py"),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.err,
            text=True,
        )
        self.q: queue.Queue = queue.Queue()
        threading.Thread(target=self._pump, daemon=True).start()
        self.pid = self.call("pid")["pid"]

    def _pump(self) -> None:
        for line in self.p.stdout:
            self.q.put(json.loads(line))
        self.q.put({"exc": "EOF"})

    def send(self, cmd: str, **kw) -> int:
        self.rid = getattr(self, "rid", 0) + 1
        self.p.stdin.write(json.dumps({"cmd": cmd, "rid": self.rid, **kw}) + "\n")
        self.p.stdin.flush()
        return self.rid

    def reply(self, rid: int, timeout: float = 600) -> dict:
        t_end = time.time() + timeout
        while True:
            try:
                out = self.q.get(timeout=max(0.01, t_end - time.time()))
            except queue.Empty:
                return {"exc": "driver_timeout"}
            if out.get("rid") == rid or out.get("exc") == "EOF":
                return out

    def call(self, cmd: str, timeout: float = 600, **kw) -> dict:
        return self.reply(self.send(cmd, **kw), timeout)

    def bg(self, tag: str, cmd: str, **kw) -> None:
        assert self.reply(self.send(cmd, bg=tag, **kw), 30).get("started") == tag

    def kill9(self) -> None:
        os.kill(self.pid, 9)

    def stop(self) -> None:
        if self.p.poll() is None:
            try:
                self.call("close", timeout=60)
            except (BrokenPipeError, OSError):
                pass
            try:
                self.p.stdin.close()
            except OSError:
                pass
            try:
                self.p.wait(30)
            except subprocess.TimeoutExpired:
                os.kill(self.pid, 9)
                self.p.wait(30)


def root(node: int, ns: str) -> str:
    return os.path.join(MNT % node, ns)


def pool_args(**kw) -> dict:
    a = dict(
        capacity_mb=128,
        slab_mb=16,
        nfiles=2,
        grace_s=2.0,
        lease_s=ARGS.lease,
        refresh_ms=100,
        layout=ARGS.layout,
    )
    a.update(kw)
    return a


def takeover_wait_s() -> float:
    """The wait an unclean takeover holds before it replays: lease/2 + 0.1 G + 1 s."""
    return ARGS.lease / 2 * 1.001 + 0.1 * pool_args()["grace_s"] + 1.0


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p / 100 * len(xs)))], 4)


def dist(xs):
    return {
        "n": len(xs),
        "p50": pct(xs, 50),
        "p90": pct(xs, 90),
        "p99": pct(xs, 99),
        "max": round(max(xs), 4) if xs else None,
        "mean": round(statistics.mean(xs), 4) if xs else None,
    }


class Run:
    """One scenario: fresh namespace dir, fresh side channel, agent logs."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.ns = "%s_%s_%d" % (ARGS.fs, name, int(time.time()))
        self.dir = os.path.join(LOGS, ARGS.fs)
        os.makedirs(self.dir, exist_ok=True)
        shutil.rmtree(SIDE, ignore_errors=True)
        os.makedirs(SIDE)
        self.agents: list[Agent] = []
        self.out: dict = {
            "fs": ARGS.fs,
            "scenario": name,
            "ns": self.ns,
            "t0": time.time(),
        }
        self.events: list = []

    def agent(self, node: int, label: str = "") -> Agent:
        a = Agent(
            node, os.path.join(self.dir, "%s_n%d%s.log" % (self.name, node, label))
        )
        self.agents.append(a)
        return a

    def ev(self, what: str, **kw) -> None:
        self.events.append(
            {"t": round(time.time() - self.out["t0"], 3), "what": what, **kw}
        )
        print(
            "[%s %s +%.1fs] %s %s"
            % (
                ARGS.fs,
                self.name,
                time.time() - self.out["t0"],
                what,
                json.dumps(kw)[:400],
            ),
            flush=True,
        )

    def finish(self) -> dict:
        for a in self.agents:
            try:
                a.stop()
            except Exception as err:  # noqa: BLE001
                self.ev("stop_failed", node=a.node, err=repr(err))
        self.out["events"] = self.events
        with open(os.path.join(self.dir, self.name + ".json"), "w") as f:
            json.dump(self.out, f, indent=1)
        return self.out


def dump_threads(pid: int, path: str) -> None:
    """Kernel state, syscall and stack of every thread of pid (py-spy hangs on D-state threads)."""  # noqa: E501
    out = subprocess.run(
        [
            "sudo",
            "bash",
            "-c",
            'for t in /proc/%d/task/*; do echo "== ${t##*/} '
            "state=$(awk '/State/{print $2}' $t/status) "
            "syscall=$(cut -d' ' -f1 $t/syscall) wchan=$(cat $t/wchan)\"; "
            "grep -q 'State:.D' $t/status && cat $t/stack; done" % pid,
        ],
        capture_output=True,
        text=True,
    ).stdout
    with open(path, "w") as f:
        f.write(out)


# Miss reasons of a validated read, reported next to the validated-read count.
# "freshness" is the plugin's "stale" (I3); the others are validation (I1).
REJECTS = ("crc", "header", "generation", "short", "freshness")


def rejects(tot: dict) -> dict:
    return {r: tot.get("stale" if r == "freshness" else r, 0) for r in REJECTS}


def wrong(counts: dict) -> int:
    return sum(
        v for k, v in counts.items() if k.endswith("wrong") or k.endswith("guard")
    )


# ---------------------------------------------------------------- probes
def scen_probe() -> dict:
    r = Run("probe")
    a, b = r.agent(1), r.agent(2)
    da, db = root(1, r.ns), root(2, r.ns)
    os.makedirs(da, exist_ok=True)
    o = r.out
    o["odirect"] = a.call("probe_odirect", dirpath=da)
    # O_DIRECT write on A, O_DIRECT read on B (held fd): visible immediately?
    a.call("fopen", key="d", path=da + "/d", direct=True, create=True)
    a.call("pwrite", key="d", off=0, nbytes=4096, byte=1)
    b.call("fopen", key="d", path=db + "/d", direct=True)
    vis = 0
    for k in range(2, 22):
        a.call("pwrite", key="d", off=0, nbytes=4096, byte=k)
        vis += b.call("pread", key="d", off=0, nbytes=4096)["bytes"] == [k]
    o["odirect_cross_visible_immediately"] = "%d/20" % vis
    # O_DIRECT append past the reader's known EOF (log tail without prealloc)
    a.call("pwrite", key="d", off=1 << 20, nbytes=4096, byte=0x22)
    o["odirect_tail_past_eof_held_fd"] = b.call(
        "pread", key="d", off=1 << 20, nbytes=4096
    )
    # O_DIRECT tail inside a preallocated (ftruncate) file: the plugin's log case
    a.call("fopen", key="t", path=da + "/t", direct=True, create=True)
    subprocess.run(["truncate", "-s", "16M", da + "/t"], check=True)
    b.call("fopen", key="t", path=db + "/t", direct=True)
    b.call("pread", key="t", off=8192, nbytes=4096)
    a.call("pwrite", key="t", off=8192, nbytes=4096, byte=0x23, sync=True)
    o["odirect_tail_prealloc_held_fd"] = b.call("pread", key="t", off=8192, nbytes=4096)
    # Buffered: held fd on B after A's write + fsync; then close-to-open
    a.call("fopen", key="g", path=da + "/g", create=True)
    a.call("pwrite", key="g", off=0, nbytes=4096, byte=0x33, sync=True)
    b.call("fopen", key="g", path=db + "/g")
    first = b.call("pread", key="g", off=0, nbytes=4096)
    a.call("pwrite", key="g", off=0, nbytes=4096, byte=0x44, sync=True)
    t0 = time.time()
    held = b.call("pread", key="g", off=0, nbytes=4096)
    o["buffered_held_fd_after_fsync"] = {
        "before": first["bytes"],
        "after": held["bytes"],
    }
    stale_s = None
    while held["bytes"] != [0x44] and time.time() - t0 < 75:
        time.sleep(0.2)
        held = b.call("pread", key="g", off=0, nbytes=4096)
    stale_s = round(time.time() - t0, 2) if held["bytes"] == [0x44] else None
    o["buffered_held_fd_stale_for_s"] = stale_s
    a.call("pwrite", key="g", off=0, nbytes=4096, byte=0x55, sync=True)
    b.call("fclose", key="g")
    b.call("fopen", key="g", path=db + "/g")
    o["buffered_reopen_after_fsync"] = b.call("pread", key="g", off=0, nbytes=4096)[
        "bytes"
    ]
    # Rename visibility with a negative dentry cached on B
    o["rename_neg_lookup_before"] = b.call("path_op", op="stat", path=db + "/r.final")
    a.call("path_op", op="create", path=da + "/r.tmp")
    a.call("path_op", op="rename", path=da + "/r.tmp", path2=da + "/r.final")
    o["rename_visible"] = b.call("wait_visible", path=db + "/r.final")
    # Unlink while B holds the file open
    a.call("fopen", key="u", path=da + "/u", create=True)
    a.call("pwrite", key="u", off=0, nbytes=4096, byte=0x66, sync=True)
    a.call("fclose", key="u")
    b.call("fopen", key="u", path=db + "/u")
    a.call("path_op", op="unlink", path=da + "/u")
    o["unlinked_read_held_fd"] = b.call("pread", key="u", off=0, nbytes=4096)
    o["unlinked_stat"] = b.call("path_op", op="stat", path=db + "/u")
    a.call("fopen", key="v", path=da + "/v", direct=True, create=True)
    a.call("pwrite", key="v", off=0, nbytes=4096, byte=0x67)
    b.call("fopen", key="v", path=db + "/v", direct=True)
    a.call("path_op", op="unlink", path=da + "/v")
    o["unlinked_read_held_fd_odirect"] = b.call("pread", key="v", off=0, nbytes=4096)
    o["unlinked_reopen_odirect"] = b.call(
        "fopen", key="v2", path=db + "/v", direct=True
    )
    # fcntl lock exclusion and release on close
    a.call("fopen", key="l", path=da + "/l", create=True)
    b.call("fopen", key="l", path=db + "/l")
    o["lock_a"] = a.call("lockf", key="l")
    o["lock_b_while_a_holds"] = b.call("lockf", key="l")
    a.call("fclose", key="l")
    t0 = time.time()
    got = b.call("lockf", key="l")
    while "err" in got and time.time() - t0 < 120:
        time.sleep(0.1)
        got = b.call("lockf", key="l")
    o["lock_b_after_a_close_s"] = round(time.time() - t0, 2) if "ok" in got else None
    return r.finish()


# ---------------------------------------------------------------- 1 + 8
def scen_1() -> dict:
    """Each of 4 owners stores 64 objects; all read the others'; visibility."""
    r = Run("s1_cross")
    ags = [r.agent(i) for i in range(1, 5)]
    for i, a in enumerate(ags, 1):
        r.ev(
            "open",
            node=i,
            res=a.call("open", root=root(i, r.ns), pool_id="n%d" % i, **pool_args()),
        )
    for i, a in enumerate(ags, 1):
        a.bg(
            "poll",
            "poll",
            pools=["n%d" % j for j in range(1, 5) if j != i],
            expect=192,
            timeout_s=120,
        )
    time.sleep(0.5)
    for i, a in enumerate(ags, 1):
        names = ["n%d:obj:%d" % (i, k) for k in range(64)]
        sizes = [(1 << 20) - (k % 3) * 1000 for k in range(64)]
        a.bg("store", "store", names=names, sizes=sizes, batch=4)
    for i, a in enumerate(ags, 1):
        s = a.call("join", tag="store")
        r.ev(
            "stored",
            node=i,
            stored=s["stored"],
            failed=s["failed_batches"],
            errors=s["errors"],
        )
    polls = {}
    for i, a in enumerate(ags, 1):
        p = a.call("join", tag="poll")
        polls[i] = p
        r.ev(
            "poll",
            node=i,
            want=p["want"],
            hit=p["hit"],
            loaded=p["loaded"],
            counts=p["counts"],
        )
    # Final sweep: every node reads all 256 objects (own and peers)
    sweep = {}
    allnames = ["n%d:obj:%d" % (i, k) for i in range(1, 5) for k in range(64)]
    allsizes = [(1 << 20) - (k % 3) * 1000 for i in range(1, 5) for k in range(64)]
    for i, a in enumerate(ags, 1):
        sweep[i] = a.call("read", names=allnames, sizes=allsizes)["counts"]
        r.ev("sweep", node=i, counts=sweep[i])
    lk = [d for p in polls.values() for d in p["lookup_delay"]]
    ld = [d for p in polls.values() for d in p["load_delay"]]
    r.out.update(
        sweep=sweep,
        cross_hits_ok=sum(c.get("peer_ok", 0) for c in sweep.values()),
        own_hits_ok=sum(c.get("own_ok", 0) for c in sweep.values()),
        wrong=sum(wrong(c) for c in sweep.values())
        + sum(
            p["counts"].get("wrong", 0) + p["counts"].get("guard", 0)
            for p in polls.values()
        ),
        poll_counts={i: p["counts"] for i, p in polls.items()},
        visibility_lookup_s=dist(lk),
        visibility_load_s=dist(ld),
        status={i: a.call("status") for i, a in enumerate(ags, 1)},
    )
    return r.finish()


# ---------------------------------------------------------------- 2
def scen_2() -> dict:
    r = Run("s2_joinleave")
    ags = {i: r.agent(i) for i in (1, 2, 3)}
    for i, a in ags.items():
        r.ev(
            "open",
            node=i,
            res=a.call("open", root=root(i, r.ns), pool_id="n%d" % i, **pool_args()),
        )
        names = ["n%d:o:%d" % (i, k) for k in range(32)]
        r.ev(
            "stored",
            node=i,
            n=a.call("store", names=names, sizes=[262144] * 32, batch=4)["stored"],
        )
    n1 = lambda i: (["n%d:o:%d" % (i, k) for k in range(32)], [262144] * 32)  # noqa: E731
    time.sleep(1)
    t_join = time.time()
    a4 = r.agent(4)
    ags[4] = a4
    r.ev(
        "join_open",
        node=4,
        res=a4.call("open", root=root(4, r.ns), pool_id="n4", **pool_args()),
    )
    p = a4.call("poll", pools=["n1", "n2", "n3"], expect=96, timeout_s=60)
    r.ev(
        "join_sees_existing",
        node=4,
        loaded=p["loaded"],
        counts=p["counts"],
        join_to_all_loaded_s=round(time.time() - t_join, 3),
    )
    r.out["join_sees_existing"] = {
        "loaded": p["loaded"],
        "counts": p["counts"],
        "after_open_s": round(time.time() - t_join, 3),
    }
    for i in (1, 2, 3):
        ags[i].bg("poll", "poll", pools=["n4"], expect=32, timeout_s=60)
    a4.call("store", names=n1(4)[0], sizes=n1(4)[1], batch=4)
    for i in (1, 2, 3):
        q = ags[i].call("join", tag="poll")
        r.ev(
            "others_see_joiner",
            node=i,
            loaded=q["loaded"],
            counts=q["counts"],
            lookup=dist(q["lookup_delay"]),
        )
        r.out.setdefault("others_see_joiner", {})[i] = {
            "loaded": q["loaded"],
            "counts": q["counts"],
        }
    # n2 leaves cleanly; its pool stays readable
    r.ev("leave", node=2, res=ags[2].call("close"))
    time.sleep(1)
    after_leave = {
        i: ags[i].call("read", names=n1(2)[0], sizes=n1(2)[1])["counts"]
        for i in (1, 3, 4)
    }
    r.ev("read_left_pool", counts=after_leave)
    r.out["read_left_pool"] = after_leave
    # n2 rejoins: clean restart, recovered keys, others rebuild on the new log
    res = ags[2].call("open", root=root(2, r.ns), pool_id="n2", **pool_args())
    r.ev("rejoin", node=2, res=res)
    r.out["rejoin"] = res
    early = ags[2].call("store", names=["n2:early:0"], sizes=[262144])
    r.out["store_right_after_clean_restart"] = early["stored"]  # free space held for G
    time.sleep(2.5)
    r.out["store_after_G"] = ags[2].call(
        "store", names=["n2:new:%d" % k for k in range(8)], sizes=[262144] * 8
    )["stored"]
    time.sleep(1.0)
    after_rejoin = {
        i: ags[i].call(
            "read",
            names=n1(2)[0] + ["n2:new:%d" % k for k in range(8)],
            sizes=[262144] * 40,
        )["counts"]
        for i in (1, 3, 4)
    }
    r.ev("read_rejoined_pool", counts=after_rejoin)
    r.out["read_rejoined_pool"] = after_rejoin
    r.out["status"] = {i: a.call("status") for i, a in ags.items()}
    r.out["wrong"] = sum(
        wrong(c) for d in (after_leave, after_rejoin) for c in d.values()
    )
    return r.finish()


# ---------------------------------------------------------------- 3
def scen_3() -> dict:
    """kill -9 an owner mid-store; readers keep its durable objects; takeover elsewhere."""  # noqa: E501
    r = Run("s3_kill9")
    ags = {i: r.agent(i) for i in (1, 2, 3, 4)}
    for i, a in ags.items():
        r.ev(
            "open",
            node=i,
            res=a.call("open", root=root(i, r.ns), pool_id="n%d" % i, **pool_args()),
        )
    ags[3].call(
        "store_loop",
        tag="w",
        prefix="n3:k",
        size=262144,
        batch=4,
        threads=2,
        max_count=320,
    )
    time.sleep(1.0)
    ags[3].kill9()
    t_kill = time.time()
    r.ev("killed", node=3)
    time.sleep(1.0)
    side = ags[1].call("side_names", pool="n3")["value"]
    names = [x[0] for x in side]
    sizes = [x[1] for x in side]
    r.ev("side_published", n=len(names))
    orphan = {
        i: ags[i].call("read", names=names, sizes=sizes)["counts"] for i in (1, 2, 4)
    }
    r.ev("read_orphan", counts=orphan)
    # Takeover of pool n3 by a new process on node 4 (rescheduled owner)
    t = r.agent(4, "_takeover")
    res = t.call("open", root=root(4, r.ns), pool_id="n3", retry_s=150, **pool_args())
    r.ev("takeover_open", res=res, since_kill_s=round(time.time() - t_kill, 2))
    t_open = time.time()
    # Unclean takeover: the new owner waits about lease/2 + 0.1 G + 1 s before
    # it replays; meanwhile its own reads of the published keys must miss.
    # kill -9 never writes clean_close, so super implies the unclean wait;
    # a takeover not recovering here skipped it.
    recovering_at_open = bool(t.call("status").get("recovering"))
    during = t.call("read", names=names, sizes=sizes)["counts"]
    expect_wait = takeover_wait_s()
    while t.call("status").get("recovering") and time.time() - t_open < 3 * expect_wait:
        time.sleep(0.2)
    waited = round(time.time() - t_open, 2)
    r.ev(
        "takeover_wait", waited_s=waited, expect_s=round(expect_wait, 2), during=during
    )
    t_open = time.time()
    # Readers resync onto the new log name
    t0 = time.time()
    while True:
        c = ags[1].call("read", names=names, sizes=sizes)["counts"]
        if (
            c.get("peer_ok", 0) >= min(len(names), res.get("recovered", 0))
            or time.time() - t0 > 30
        ):
            break
        time.sleep(0.1)
    r.ev("reader_resync", counts=c, after_open_s=round(time.time() - t_open, 2))
    after = {
        i: ags[i].call("read", names=names, sizes=sizes)["counts"] for i in (1, 2, 4)
    }
    own_after = t.call("read", names=names, sizes=sizes)["counts"]
    r.ev("read_after_takeover", counts=after, owner=own_after)
    # First successful store after the wait (free space held G after it)
    t0 = time.time()
    first = None
    while time.time() - t0 < ARGS.lease + 30:
        s = t.call(
            "store", names=["n3:t:%d" % int((time.time() - t0) * 10)], sizes=[262144]
        )
        if s["stored"]:
            first = round(time.time() - t_open, 2)
            break
        time.sleep(0.5)
    r.ev("first_store_after_takeover", after_open_s=first, status=t.call("status"))
    r.out.update(
        published_before_kill=len(names),
        orphan_reads=orphan,
        takeover=res,
        # The open returns at once; the wait runs after it (recovering).
        takeover_open_call_s=res.get("waited_s"),
        takeover_wait_expected=ARGS.layout == "extent",
        takeover_wait_expected_why="kill -9: super has clean_close false"
        if ARGS.layout == "extent"
        else "segment layout: nothing is reused, so no wait",
        takeover_recovering_at_open=recovering_at_open,
        takeover_recover_wait_s=waited,
        takeover_expected_wait_s=round(expect_wait, 2),
        takeover_wait_ok=(
            recovering_at_open and expect_wait - 1 <= waited <= expect_wait + 5
            if ARGS.layout == "extent"
            else not recovering_at_open and waited < 1.0
        ),
        own_reads_during_wait=during,
        after_takeover=after,
        owner_reads=own_after,
        first_store_after_open_s=first,
        wrong=sum(
            wrong(c)
            for c in list(orphan.values()) + list(after.values()) + [own_after, during]
        ),
    )
    ags[3].p.wait(10)
    r.agents.remove(ags[3])
    return r.finish()


# ---------------------------------------------------------------- 5
def scen_5() -> dict:
    r = Run("s5_capacity")
    ags = {i: r.agent(i) for i in (1, 2, 3, 4)}
    cap = 64
    for i, a in ags.items():
        a.call(
            "open", root=root(i, r.ns), pool_id="n%d" % i, **pool_args(capacity_mb=cap)
        )
    for i, a in ags.items():
        a.bg(
            "fill",
            "store",
            names=["n%d:c:%d" % (i, k) for k in range(80)],
            sizes=[1 << 20] * 80,
            batch=1,
        )
    res = {}
    for i, a in ags.items():
        s = a.call("join", tag="fill")
        st = a.call("status")
        res[i] = {
            "stored": s["stored"],
            "failed_batches": s["failed_batches"],
            "usage": st["usage"],
            "capacity": st["capacity_bytes"],
            "free": st["free_bytes"],
            "alloc_fail_other": st["alloc_fail_other"],
        }
    r.ev("filled", res=res)
    # delete 16, re-store at once (held for G), then after G
    q = {}
    for i, a in ags.items():
        a.call("delete", names=["n%d:c:%d" % (i, k) for k in range(16)])
        now = a.call(
            "store",
            names=["n%d:d:%d" % (i, k) for k in range(16)],
            sizes=[1 << 20] * 16,
        )
        st = a.call("status")
        q[i] = {
            "store_during_grace": now["stored"],
            "quarantined": st["quarantined_bytes"],
            "alloc_fail_quarantine": st["alloc_fail_quarantine"],
        }
    time.sleep(2.5)
    for i, a in ags.items():
        q[i]["store_after_grace"] = a.call(
            "store",
            names=["n%d:d:%d" % (i, k) for k in range(16)],
            sizes=[1 << 20] * 16,
        )["stored"]
        st = a.call("status")
        q[i]["usage_after"] = st["usage"]
    r.ev("grace", res=q)
    peers_view = ags[1].call("status")
    r.out.update(
        fill=res,
        grace=q,
        total_usage=sum(v["usage"] for v in res.values()),
        total_capacity=sum(v["capacity"] for v in res.values()),
        peer_entries_seen_by_n1=peers_view.get("peer_entries"),
        global_cap="not implemented (PR 4: global_capacity_gb)",
    )
    return r.finish()


def scen_5b() -> dict:
    """ENOSPC: one pool larger than the free space of the filesystem."""
    r = Run("s5b_enospc")
    a = r.agent(1)
    st = os.statvfs(MNT % 1)
    free_mb = st.f_bavail * st.f_frsize >> 20
    cap = (free_mb // 64 + 4) * 64
    r.ev(
        "open",
        res=a.call(
            "open",
            root=root(1, r.ns),
            pool_id="n1",
            **pool_args(capacity_mb=cap, slab_mb=64, refresh_ms=1000),
        ),
        free_mb=free_mb,
    )
    n = (free_mb + 256) // 4
    s = a.call(
        "store",
        names=["e:%d" % k for k in range(n)],
        sizes=[4 << 20] * n,
        batch=4,
        timeout=1800,
    )
    st = a.call("status")
    r.ev(
        "filled",
        stored=s["stored"],
        failed=s["failed_batches"],
        errors=s["errors"],
        status=st,
    )
    rd = a.call("read", names=["e:%d" % k for k in range(n)], sizes=[4 << 20] * n)[
        "counts"
    ]
    r.out.update(
        free_mb=free_mb,
        capacity_mb=cap,
        stored=s["stored"],
        failed_batches=s["failed_batches"],
        errors=s["errors"],
        status=st,
        reads=rd,
        wrong=wrong(rd),
    )
    out = r.finish()
    shutil.rmtree(
        root(1, r.ns), ignore_errors=True
    )  # give the space back to later runs
    return out


# ---------------------------------------------------------------- 6
def scen_6() -> dict:
    return {g: race("s6_race_g%s" % g, g) for g in ARGS.race_g}


def scen_6l() -> dict:
    """Segment layout: the owner's payload lands 50 ms after its PUT is
    published (a client that buffers O_DIRECT writes); readers read at once,
    so header and CRC checks are all that stand between them and zeros."""
    return {"s6l_late_data": race("s6l_late_data", 1.0, late=True)}


def scen_6f() -> dict:
    """Fault-injected race: G undersized and the readers' freshness check
    bypassed (frozen BOOTTIME), so stale entries reach reused extents and only
    header and CRC checks stand between them and wrong bytes. Run twice: with
    the filesystem's own write order, and with data blocks written last first
    on the owner (forces CRC rejects on a client that lands writes in order)."""
    out = {}
    for reorder in (False, True):
        name = "s6f_fault_g%s%s" % (ARGS.fault_g, "_reorder" if reorder else "")
        out[name] = race(name, ARGS.fault_g, fault=True, reorder=reorder)
    return out


def race(
    name: str, g: float, fault: bool = False, reorder: bool = False, late: bool = False
) -> dict:
    r = Run(name)
    lease = ARGS.lease
    ags = {i: r.agent(i) for i in (1, 2, 3, 4)}
    opens = {
        i: a.call(
            "open",
            root=root(i, r.ns),
            pool_id="n%d" % i,
            freeze_boottime=fault and i != 1,
            reorder_writes=reorder and i == 1,
            late_data=late and i == 1,
            **pool_args(
                capacity_mb=8, slab_mb=2, grace_s=g, lease_s=lease, refresh_ms=100
            ),
        )
        for i, a in ags.items()
    }
    r.out.update(G=g, lease_s=lease, opens=opens)
    if not all(o.get("ok") for o in opens.values()):
        r.out["passed"] = False
        r.ev("open_failed", opens=opens)
        r.finish()
        raise RuntimeError("%s: open refused: %s" % (name, opens))
    time.sleep(1)
    for i in (2, 3, 4):
        ags[i].bg("rd", "race_reader", owner="n1", duration_s=ARGS.race_s, window=48)
    own = ags[1].call("race_owner", duration_s=ARGS.race_s, live=16)
    rd = {i: ags[i].call("join", tag="rd") for i in (2, 3, 4)}
    tot = {}
    for v in rd.values():
        for k, c in v["counts"].items():
            tot[k] = tot.get(k, 0) + c
    # 'ok' = validated and byte-equal; others are fail-closed misses
    res = {
        "G": g,
        "lease_s": lease,
        "fault_injected": fault,
        "reordered_writes": reorder,
        "owner": own,
        "readers": rd,
        "total": tot,
        "validated_reads": tot.get("ok", 0),
        "rejects": rejects(tot),
        "wrong": tot.get("wrong", 0) + tot.get("guard", 0),
        "capacity_turnovers": round(own["stored"] * (262144 + 8192) / (8 << 20), 1),
    }
    # A fault run without a single reject did not test what it injected:
    # neither passed nor failed (table.py shows it as not exercised).
    exercised = not (fault or late) or any(res["rejects"].values())
    res["passed"] = (
        res["wrong"] == 0 and res["validated_reads"] > 0 and own["fenced"] is None
        if exercised
        else None
    )
    r.out.update(res)
    r.ev("race", G=g, lease_s=lease, total=tot, rejects=res["rejects"], owner=own)
    r.finish()
    return res


# ---------------------------------------------------------------- 7
def scen_7() -> dict:
    """Partition the owner of n3, take its pool over elsewhere, heal, look for late writes."""  # noqa: E501
    r = Run("s7_partition")
    ags = {i: r.agent(i) for i in (1, 2, 3)}
    for i, a in ags.items():
        r.ev(
            "open",
            node=i,
            res=a.call(
                "open",
                root=root(i, r.ns),
                pool_id="n%d" % i,
                **pool_args(capacity_mb=64),
            ),
        )
    pre = ["n3:pre:%d" % k for k in range(24)]
    ags[3].call("store", names=pre, sizes=[1 << 20] * 24, batch=4)
    time.sleep(0.5)
    r.ev(
        "pre_reads",
        counts={
            i: ags[i].call("read", names=pre, sizes=[1 << 20] * 24)["counts"]
            for i in (1, 2)
        },
    )
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "cut", "3"], check=True
    )
    t_cut = time.time()
    r.ev("cut", node=3)
    # Writes issued after the partition: these may land after a takeover (R7)
    ags[3].call(
        "store_loop",
        tag="z",
        prefix="n3:zombie",
        size=1 << 20,
        batch=2,
        threads=4,
        max_count=16,
    )
    time.sleep(2)
    r.ev(
        "reads_during_partition",
        counts={
            i: ags[i].call("read", names=pre, sizes=[1 << 20] * 24)["counts"]
            for i in (1, 2)
        },
    )
    t = r.agent(1, "_takeover")
    res = t.call(
        "open",
        root=root(1, r.ns),
        pool_id="n3",
        retry_s=300,
        **pool_args(capacity_mb=64),
    )
    r.ev("takeover_open", res=res, since_cut_s=round(time.time() - t_cut, 2))
    t_open = time.time()
    # The new owner (an unclean takeover) stores nothing during its wait and
    # holds its free space for G after it, then fills the pool.
    fill_after_s = takeover_wait_s() + pool_args()["grace_s"]
    t.call(
        "store_loop",
        tag="f",
        prefix="T",
        size=1 << 20,
        batch=1,
        threads=1,
        max_count=40,
    )
    t0 = time.time()
    while time.time() - t0 < fill_after_s + 60:
        ls = t.call("loop_stats", tag="f")
        if ls["stored"] >= 36:
            break
        time.sleep(1)
    time.sleep(3)
    fill = t.call("stop_loop", tag="f")
    r.ev(
        "takeover_filled",
        stored=fill["stored"],
        first_after_open_s=(
            round(fill["last_ok_t"] - t_open, 2) if fill["last_ok_t"] else None
        ),
        status=t.call("status"),
    )
    status3 = ags[3].call("status", timeout=5)
    r.ev("zombie_status_while_cut", status=status3)
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "heal", "3"], check=True
    )
    r.ev("heal", node=3, cut_s=round(time.time() - t_cut, 2))
    # let the zombie's client recover and its queued writes complete or fail
    z = None
    t0 = time.time()
    while time.time() - t0 < 180:
        z = ags[3].call("status", timeout=10)
        if "exc" not in z and z.get("fenced"):
            break
        time.sleep(2)
    time.sleep(10)
    zl = ags[3].call("stop_loop", tag="z", join_s=60, timeout=120)
    r.ev("zombie_after_heal", status=z, loop=zl)
    tside = [
        x for x in t.call("side_names", pool="n3")["value"] if x[0].startswith("T")
    ]
    tn, ts = [x[0] for x in tside], [x[1] for x in tside]
    sweep = {
        i: ags[i].call("read", names=tn + pre, sizes=ts + [1 << 20] * 24)["counts"]
        for i in (1, 2)
    }
    own = t.call("read", names=tn + pre, sizes=ts + [1 << 20] * 24)["counts"]
    zombie_pub = [
        x[0]
        for x in t.call("side_names", pool="n3")["value"]
        if x[0].startswith("n3:zombie")
    ]
    r.ev(
        "sweep_after_heal",
        readers=sweep,
        new_owner=own,
        zombie_published=len(zombie_pub),
    )
    r.out.update(
        takeover=res,
        takeover_wait_after_cut_s=round(t_open - t_cut, 2),
        zombie_status=z,
        zombie_loop=zl,
        zombie_published=zombie_pub,
        sweep=sweep,
        new_owner_reads=own,
        new_owner_status=t.call("status"),
        wrong=sum(wrong(c) for c in sweep.values()) + wrong(own),
    )
    return r.finish()


def scen_7b() -> dict:
    """While owner n3 is partitioned, can n1 still read a healthy peer (n2)?"""
    r = Run("s7b_partition_bystander")
    ags = {i: r.agent(i) for i in (1, 2, 3)}
    for i, a in ags.items():
        a.call(
            "open", root=root(i, r.ns), pool_id="n%d" % i, **pool_args(capacity_mb=64)
        )
    names = {i: ["n%d:b:%d" % (i, k) for k in range(8)] for i in (2, 3)}
    for i in (2, 3):
        ags[i].call("store", names=names[i], sizes=[262144] * 8)
    time.sleep(1)

    def probe() -> dict:
        out = {}
        for i in (2, 3):
            t = time.time()
            res = ags[1].call("read", names=names[i], sizes=[262144] * 8, timeout=90)
            # A failed or timed-out call is recorded, not a KeyError.
            out[i] = res.get("counts") or {
                "call_%s" % (res.get("exc") or res.get("error")): 8
            }
            out["%d_s" % i] = round(time.time() - t, 3)
        return out

    r.ev(
        "before_cut",
        reads=probe(),
        age=ags[1].call("status").get("oldest_refresh_age_s"),
    )
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "cut", "3"], check=True
    )
    t_cut = time.time()
    samples = []
    while time.time() - t_cut < ARGS.lease + 30:
        time.sleep(3)
        st = ags[1].call("status", timeout=60)
        if (
            len(samples) == 1
        ):  # in the stall window: which syscall do n1's threads sit in?
            dump_threads(ags[1].pid, os.path.join(r.dir, r.name + "_n1_threads.txt"))
        samples.append(
            {
                "t": round(time.time() - t_cut, 1),
                "reads": probe(),
                "oldest_refresh_age_s": st.get("oldest_refresh_age_s"),
            }
        )
        r.ev("sample", **samples[-1])
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "heal", "3"], check=True
    )
    time.sleep(5)
    r.ev("after_heal", reads=probe())
    r.out.update(
        samples=samples,
        wrong=sum(
            wrong(c)
            for s_ in samples
            for c in s_["reads"].values()
            if isinstance(c, dict)
        ),
    )
    return r.finish()


def scen_7c() -> dict:
    """NFS emulation of the CephFS cap stall: only n1's path to n3's pool blocks.

    n1's view of pools/n3 is over-mounted with a second NFS mount made from
    netns lmcn4; cutting lmcn4 then hangs every syscall n1 makes on n3's files
    (hard mount) while n2 stays healthy and n3 itself keeps running. Same probe
    as 7b: n1 reads n2's and n3's objects every 3 s.
    """
    r = Run("s7c_blocked_peer_path")
    ags = {3: r.agent(3)}
    ags[3].call("open", root=root(3, r.ns), pool_id="n3", **pool_args(capacity_mb=64))
    over = os.path.join(root(1, r.ns), "pools", "n3")
    src = "10.77.0.254:%s/nfs/%s/pools/n3" % (SRV, r.ns)
    subprocess.run(
        [
            "sudo",
            "nsenter",
            "--net=/run/netns/lmcn4",
            "mount",
            "-t",
            "nfs",
            "-o",
            "vers=4.2,proto=tcp,hard,rsize=1048576,wsize=1048576",
            src,
            over,
        ],
        check=True,
    )
    for i in (1, 2):
        ags[i] = r.agent(i)
        ags[i].call(
            "open", root=root(i, r.ns), pool_id="n%d" % i, **pool_args(capacity_mb=64)
        )
    names = {i: ["n%d:b:%d" % (i, k) for k in range(8)] for i in (2, 3)}
    for i in (2, 3):
        ags[i].call("store", names=names[i], sizes=[262144] * 8)
    time.sleep(1)

    def probe() -> dict:
        out = {}
        for i in (2, 3):
            t = time.time()
            res = ags[1].call("read", names=names[i], sizes=[262144] * 8, timeout=90)
            out[i] = res.get("counts") or {
                "call_%s" % (res.get("exc") or res.get("error")): 8
            }
            out["%d_s" % i] = round(time.time() - t, 3)
        return out

    r.ev("before_cut", reads=probe(), status=ags[1].call("status"))
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "cut", "4"], check=True
    )
    t_cut = time.time()
    samples = []
    while time.time() - t_cut < 21:
        time.sleep(3)
        if len(samples) == 1:
            dump_threads(ags[1].pid, os.path.join(r.dir, r.name + "_n1_threads.txt"))
        samples.append({"t": round(time.time() - t_cut, 1), "reads": probe()})
        r.ev("sample", **samples[-1])
    st = ags[1].call("status", timeout=60)
    r.ev("status_while_cut", status=st)
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "heal", "4"], check=True
    )
    time.sleep(5)
    r.ev("after_heal", reads=probe())
    for a in ags.values():
        a.stop()
    subprocess.run(["sudo", "umount", over], check=False)
    r.out.update(
        samples=samples,
        status_while_cut=st,
        wrong=sum(
            wrong(c)
            for s_ in samples
            for c in s_["reads"].values()
            if isinstance(c, dict)
        ),
    )
    return r.finish()


def scen_7d() -> dict:
    """NFS emulation of a blocked registry: only n1's path to the registry hangs.

    n1's registry file is bind-mounted from a second NFS mount made from netns
    lmcn4; cutting lmcn4 then hangs n1's registry fstat (hard mount) while
    every pool's files stay reachable. Same probe as 7b: n1 reads n2's and
    n3's objects every 3 s; both must stay readable.
    """
    r = Run("s7d_blocked_registry")
    ags = {3: r.agent(3)}
    ags[3].call("open", root=root(3, r.ns), pool_id="n3", **pool_args(capacity_mb=64))
    side = os.path.join(_MNT, "n4reg")
    subprocess.run(["sudo", "mkdir", "-p", side], check=True)
    src = "10.77.0.254:%s/nfs/%s" % (SRV, r.ns)
    reg = os.path.join(root(1, r.ns), "registry")
    subprocess.run(
        [
            "sudo",
            "nsenter",
            "--net=/run/netns/lmcn4",
            "mount",
            "-t",
            "nfs",
            "-o",
            "vers=4.2,proto=tcp,hard,rsize=1048576,wsize=1048576",
            src,
            side,
        ],
        check=True,
    )
    subprocess.run(
        ["sudo", "mount", "--bind", os.path.join(side, "registry"), reg], check=True
    )
    for i in (1, 2):
        ags[i] = r.agent(i)
        ags[i].call(
            "open", root=root(i, r.ns), pool_id="n%d" % i, **pool_args(capacity_mb=64)
        )
    names = {i: ["n%d:b:%d" % (i, k) for k in range(8)] for i in (2, 3)}
    for i in (2, 3):
        ags[i].call("store", names=names[i], sizes=[262144] * 8)
    time.sleep(1)

    def probe() -> dict:
        out = {}
        for i in (2, 3):
            t = time.time()
            res = ags[1].call("read", names=names[i], sizes=[262144] * 8, timeout=90)
            out[i] = res.get("counts") or {
                "call_%s" % (res.get("exc") or res.get("error")): 8
            }
            out["%d_s" % i] = round(time.time() - t, 3)
        return out

    r.ev("before_cut", reads=probe(), status=ags[1].call("status"))
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "cut", "4"], check=True
    )
    t_cut = time.time()
    samples = []
    while time.time() - t_cut < 21:
        time.sleep(3)
        if len(samples) == 1:
            dump_threads(ags[1].pid, os.path.join(r.dir, r.name + "_n1_threads.txt"))
        samples.append({"t": round(time.time() - t_cut, 1), "reads": probe()})
        r.ev("sample", **samples[-1])
    st = ags[1].call("status", timeout=60)
    r.ev("status_while_cut", status=st)
    subprocess.run(
        ["sudo", "bash", os.path.join(HERE, "net.sh"), "heal", "4"], check=True
    )
    time.sleep(5)
    r.ev("after_heal", reads=probe())
    for a in ags.values():
        a.stop()
    subprocess.run(["sudo", "umount", reg], check=False)
    subprocess.run(["sudo", "umount", "-f", "-l", side], check=False)
    r.out.update(
        samples=samples,
        status_while_cut=st,
        wrong=sum(
            wrong(c)
            for s_ in samples
            for c in s_["reads"].values()
            if isinstance(c, dict)
        ),
    )
    return r.finish()


# ---------------------------------------------------------------- ops
def counters(a: Agent, mnt: str) -> dict:
    if ARGS.counters == "nfs":
        return a.call("mountstats", mnt=mnt)["ops"]
    if ARGS.counters == "gluster":
        txt = subprocess.run(
            ["sudo", "gluster", "volume", "profile", "lmc", "info", "incremental"],
            capture_output=True,
            text=True,
        ).stdout
        ops: dict = {}
        for ln in txt.splitlines():
            parts = ln.split()
            # "%-latency Avg Min Max No.ofcalls Fop"
            if len(parts) >= 6 and parts[-1].isupper() and parts[-2].isdigit():
                ops[parts[-1]] = ops.get(parts[-1], 0) + int(parts[-2])
        return ops
    if ARGS.counters == "ceph":
        txt = subprocess.run(
            ["sudo", "bash", os.path.join(HERE, "ceph.sh"), "mdsops"],
            capture_output=True,
            text=True,
        ).stdout
        try:
            return json.loads(txt)
        except ValueError:
            return {}
    return {}


def delta(a: dict, b: dict) -> dict:
    return {
        k: b.get(k, 0) - a.get(k, 0)
        for k in set(a) | set(b)
        if b.get(k, 0) - a.get(k, 0)
    }


def scen_ops() -> dict:
    """Metadata/data RPCs per plugin operation (FS-side counters, no heartbeat, manual ticks)."""  # noqa: E501
    r = Run("ops")
    a, b = r.agent(1), r.agent(2)
    ma, mb = MNT % 1, MNT % 2
    kw = pool_args(heartbeat=False, manual_tick=True)
    a.call("open", root=root(1, r.ns), pool_id="n1", **kw)
    b.call("open", root=root(2, r.ns), pool_id="n2", **kw)
    res = {}

    def measure(label, agent, mnt, cmd, n_units, **args):
        c0 = counters(agent, mnt)
        out = agent.call(cmd, **args)
        c1 = counters(agent, mnt)
        # gluster's "profile info incremental" already reports the interval since the last call  # noqa: E501
        d = c1 if ARGS.counters == "gluster" else delta(c0, c1)
        res[label] = {
            "units": n_units,
            "ops": d,
            "per_unit": {k: round(v / n_units, 2) for k, v in d.items()},
            "res": str(out)[:200],
        }
        r.ev(label, **res[label])

    measure(
        "store_batch1_x8",
        a,
        ma,
        "store",
        8,
        names=["s1:%d" % k for k in range(8)],
        sizes=[1 << 20] * 8,
        batch=1,
    )
    measure(
        "store_batch8_x1",
        a,
        ma,
        "store",
        1,
        names=["s8:%d" % k for k in range(8)],
        sizes=[1 << 20] * 8,
        batch=8,
    )
    measure(
        "own_load_x8",
        a,
        ma,
        "read",
        8,
        names=["s1:%d" % k for k in range(8)],
        sizes=[1 << 20] * 8,
    )
    b.call("tick", n=3)  # discover + first refresh
    measure("peer_tick_idle_x20", b, mb, "tick", 20, n=20)
    measure(
        "peer_load_x8",
        b,
        mb,
        "read",
        8,
        names=["s1:%d" % k for k in range(8)],
        sizes=[1 << 20] * 8,
    )
    measure("delete_x1", a, ma, "delete", 1, names=["s1:0"])
    measure(
        "delete_batch8_x1", a, ma, "delete", 1, names=["s8:%d" % k for k in range(8)]
    )
    measure("peer_tick_after_dels_x1", b, mb, "tick", 1, n=1)
    measure("heartbeat_x1", a, ma, "hb", 1)
    r.out["ops"] = res
    return r.finish()


def main() -> None:
    global ARGS
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--counters", default="none")
    ap.add_argument("--scen", default="probe,1,2,3,5,6,7,ops")
    ap.add_argument("--lease", type=float, default=30.0)
    ap.add_argument("--race-s", type=float, default=60.0)
    ap.add_argument(
        "--race-g", type=lambda s: [float(x) for x in s.split(",")], default=[1.0, 0.1]
    )
    # 6f: an undersized G (one refresh_ms is 0.1 s) with freshness bypassed.
    ap.add_argument("--fault-g", type=float, default=0.05)
    ap.add_argument("--layout", default="extent", choices=["extent", "segment"])
    ARGS = ap.parse_args()
    summary = {}
    for s in ARGS.scen.split(","):
        fn = globals()["scen_" + s]
        t0 = time.time()
        try:
            summary[s] = fn()
        except Exception as err:  # noqa: BLE001
            # Standard
            import traceback

            traceback.print_exc()
            summary[s] = {"driver_exc": repr(err)}
        print("=== %s done in %.0fs" % (s, time.time() - t0), flush=True)


if __name__ == "__main__":
    main()
