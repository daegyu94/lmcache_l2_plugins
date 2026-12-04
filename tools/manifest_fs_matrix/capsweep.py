# SPDX-License-Identifier: Apache-2.0
"""manifest_fs sensitivity to the number of live objects.

Per size S (GiB per instance, 1 MiB objects, so S x 1024 entries per pool):
four instances fill their pools concurrently; then on n1 we measure the time
until every instance's keys are found, the resident memory added by the index
(own pool + three peers), and lookup latency; then n1 restarts (clean close,
reopen: replay of its own log and of the peers' logs) and we measure the time
from reopen until every key is found again, and its memory.

usage: capsweep.py --fs NAME [--sizes 8,32,128] [--size-kb 1024]
"""

# Standard
import argparse
import json
import os
import subprocess
import threading
import time

# Third Party
from mixed import NODES, SPAN
from perf import adapter, ops_delta, srv_ops
from settings import LOGS, MNT
from vis import Agent, wait_dir


def each(agents: dict, fn) -> dict:
    res, errs = {}, []

    def one(i: int) -> None:
        try:
            res[i] = fn(i)
        except Exception as e:  # noqa: BLE001 - reported with the run
            errs.append("n%d: %r" % (i, e))

    ts = [threading.Thread(target=one, args=(i,)) for i in agents]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    if errs:
        raise RuntimeError("; ".join(errs))
    return res


def run(size_gib: int, a, logdir: str) -> dict:
    ns = "cap_%d_%d" % (size_gib, int(time.time() * 1000))
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in NODES:
        wait_dir(i, os.path.join(MNT + "/n%d" % i, ns))
    obj = a.size_kb * 1024
    batches = size_gib * (1 << 30) // (obj * a.keys)
    base = adapter("manifest_fs", 1, ns, size_gib * 1.25 + 2, pool_size=200_000)
    cfgs, agents, out = {}, {}, {"size_gib": size_gib, "entries_per_pool": batches * a.keys}

    def start(i: int, tag: str) -> float:
        agents[i] = Agent(i, os.path.join(logdir, "%s_%s_n%d.log" % (ns, tag, i)))
        t = time.monotonic()
        agents[i].call("open", cfg=cfgs[i], size=obj, keys=2 * a.keys * a.workers, align=a.align)
        agents[i].call("prep", n=a.keys, workers=a.workers)
        return time.monotonic() - t

    try:
        for i in NODES:
            cfg = json.loads(json.dumps(base).replace(MNT + "/n1/", MNT + "/n%d/" % i))
            cfg["adapter_params"]["pool_id"] = "n%d" % i
            cfgs[i] = cfg
            start(i, "a")
        out["rss0_mib"] = agents[1].call("rss")["rss_mib"]
        t = time.monotonic()
        fills = each(agents, lambda i: agents[i].call("fill", own_off=i * SPAN, batches=batches))
        out["fill_s"] = round(time.monotonic() - t, 1)
        out["fill_store_ms"] = {i: {k: r[k] for k in ("store_p50_ms", "store_p99_ms", "store_max_ms")}
                                for i, r in fills.items()}
        out["fill_gc"] = {i: r.get("gc") for i, r in fills.items()}
        offs = sorted(o for r in fills.values() for o in r["ok"])
        out["entries_total"] = len(offs) * a.keys
        # Logs are applied in order: each pool's newest batch found means all
        # of it is; 256 random batches check that. lookup_lat's hit ratio
        # then covers a further 2000.
        import random

        probe = [max(r["ok"]) for r in fills.values()] + random.Random(0).sample(offs, min(256, len(offs)))
        rdy = agents[1].call("ready", offs=probe, timeout=900)
        out["catchup_after_fill_s"] = rdy["s"]
        out["missing_after_fill"] = rdy["missing"]
        out["rss_mib"] = agents[1].call("rss")["rss_mib"]
        # Manifest size: n1's log files (own pool) after the fill.
        pdir = os.path.join(MNT + "/n1", ns, "mfs", "pools", "n1")
        out["log_mib"] = round(sum(os.path.getsize(os.path.join(pdir, f)) for f in os.listdir(pdir)
                                   if f.startswith("log.")) / (1 << 20), 2) if os.path.isdir(pdir) else None
        # Idle cost of following the manifests: no traffic for --idle-s; n1's
        # CPU and the servers' operations over that time.
        if a.idle_s:
            c0, s0 = agents[1].call("rss")["cpu_s"], srv_ops(a.srvstats)
            time.sleep(a.idle_s)
            out["idle_cpu_pct"] = round(100 * (agents[1].call("rss")["cpu_s"] - c0) / a.idle_s, 2)
            out["idle_srv_ops"] = ops_delta(s0, srv_ops(a.srvstats))
        out["lookup"] = agents[1].call("lookup_lat", offs=offs, reps=a.lookups, seed=1)
        # restart n1: clean close, reopen (own replay + peers' logs from start)
        agents.pop(1).close()
        t = time.monotonic()
        out["reopen_s"] = round(start(1, "b"), 2)
        rdy = agents[1].call("ready", offs=probe, timeout=900)
        out["restart_to_all_visible_s"] = round(time.monotonic() - t, 2)
        out["missing_after_restart"] = rdy["missing"]
        out["rss_after_restart_mib"] = agents[1].call("rss")["rss_mib"]
        out["lookup_after_restart"] = agents[1].call("lookup_lat", offs=offs, reps=a.lookups, seed=2)
        grown = out["rss_mib"] - out["rss0_mib"]
        out["index_bytes_per_entry"] = round(grown * (1 << 20) / max(1, out["entries_total"]), 1)
    finally:
        for ag in agents.values():
            ag.close()
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--sizes", default="8,32,128")
    ap.add_argument("--size-kb", type=int, default=1024)
    ap.add_argument("--keys", type=int, default=32)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--align", type=int, default=1 << 20)
    ap.add_argument("--lookups", type=int, default=2000)
    ap.add_argument("--idle-s", type=float, default=0.0, help="measure idle manifest-following cost for this long")
    ap.add_argument("--srvstats", default="none", choices=["none", "nfs", "ceph", "lattice", "gluster"])
    a = ap.parse_args()
    logdir = os.path.join(LOGS, a.fs, "capsweep")
    os.makedirs(logdir, exist_ok=True)
    res = []
    for s in [int(x) for x in a.sizes.split(",")]:
        try:
            r = run(s, a, logdir)
        except Exception as e:  # noqa: BLE001 - a failed size is a result
            r = {"size_gib": s, "failed": repr(e)[:400]}
        res.append(r)
        print("CAP", json.dumps(r), flush=True)
        with open(os.path.join(logdir, "capsweep.json"), "w") as f:
            json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
