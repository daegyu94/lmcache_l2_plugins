# SPDX-License-Identifier: Apache-2.0
"""Four instances at once, as a serving fleet: each stores its own keys back
to back while it looks up the other instances' keys. Measures lookup latency
under load, store throughput and the server's metadata requests.

All instances share one namespace: file-per-key adapters one directory (any
instance reads any key), manifest_fs one root with a pool per instance.

usage: mixed.py --fs NAME [--kinds ...] [--secs 60] [--keys 32] [--size-kb 1024]
"""

# Standard
import argparse
import json
import os
import shlex
import socket
import subprocess
import threading
import time

# Third Party
from perf import adapter, srv_ops, ops_delta
from settings import LOGS, MNT, get, on
from vis import Agent, wait_dir

NODES = (1, 2, 3, 4)
SIDE_MNT = "/mnt/lmcache-l2/side"  # the side channel's NFS mount on each host


def side_ops() -> dict:
    """RPCs of the side channel mount, all hosts: they reach the same nfsd
    as an NFS DFS under test and must not count as its metadata traffic."""
    script = (
        "import sys\n"
        "d={'data':0,'meta':0};on=False\n"
        "for ln in open('/proc/self/mountstats'):\n"
        "    if ln.startswith('device '):\n"
        "        on=' %s ' % sys.argv[1] in ln\n"
        "    elif on and ':' in ln and ln.strip().split(':')[0].isupper():\n"
        "        op,rest=ln.strip().split(':',1);f=rest.split()\n"
        "        if len(f)>=8 and f[0].isdigit():\n"
        "            d['data' if op in ('READ','WRITE','COMMIT') else 'meta']+=int(f[0])\n"
        "print(d['data'],d['meta'])\n"
    )
    tot = {"data": 0, "meta": 0}
    hosts = sorted({h for h in (get("LMC_NODE_HOSTS", "") or "").split()}) or [""]
    for h in hosts:
        argv = ["python3", "-c", script, SIDE_MNT]
        cmd = (
            argv
            if not h or h == socket.gethostname()
            else ["ssh", "-T", h, shlex.join(argv)]
        )
        out = subprocess.run(cmd, capture_output=True, text=True).stdout.split()
        if len(out) == 2:
            tot["data"] += int(out[0])
            tot["meta"] += int(out[1])
    return tot


SPAN = 10_000_000  # key index range per instance


def run(kind: str, a, logdir: str) -> dict:
    ns = "mixed_%s_%d" % (kind, int(time.time() * 1000))
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in NODES:
        wait_dir(i, os.path.join(MNT + "/n%d" % i, ns))
    base = adapter(kind, 1, ns, 64.0, pool_size=200_000)
    agents = {}
    try:
        for i in NODES:
            cfg = json.loads(json.dumps(base).replace(MNT + "/n1/", MNT + "/n%d/" % i))
            if kind == "manifest_fs":
                cfg["adapter_params"]["pool_id"] = "n%d" % i
            agents[i] = Agent(i, os.path.join(logdir, "%s_n%d.log" % (ns, i)))
            agents[i].call(
                "open", cfg=cfg, size=a.size_kb * 1024, keys=a.keys, align=a.align
            )
        before = srv_ops(a.srvstats)
        side0 = side_ops()
        out = {}

        def go(i: int) -> None:
            peers = [j * SPAN for j in NODES if j != i]
            out[i] = agents[i].call(
                "mixed",
                tag=ns,
                own_off=i * SPAN,
                peer_offs=peers,
                n=a.keys,
                secs=a.secs,
                lookup_every_s=a.lookup_every_s,
            )

        ts = [threading.Thread(target=go, args=(i,)) for i in NODES]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        srv = ops_delta(before, srv_ops(a.srvstats))
        side1 = side_ops()
        side = {k: side1[k] - side0[k] for k in side0}
        if a.srvstats == "nfs" and "meta" in srv:
            # the side channel's RPCs reach the same nfsd: not the adapters'
            srv["side_meta"], srv["side_data"] = side["meta"], side["data"]
            srv["meta"] -= side["meta"]
            srv["data"] -= side["data"]
    finally:
        for ag in agents.values():
            ag.close()
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])
    agg = {
        "store_gibps_sum": round(sum(r["store_gibps"] for r in out.values()), 3),
        "lookup_p50_ms_max": max(r["lookup_p50_ms"] for r in out.values()),
        "lookup_p99_ms_max": max(r["lookup_p99_ms"] for r in out.values()),
        "lookups": sum(r["lookups"] for r in out.values()),
        # Of batches a peer had already stored: the share the fleet can reuse.
        "stored_hit_ratio_mean": round(
            sum(r["hit_ratio"] or 0 for r in out.values()) / len(out), 3
        ),
        "stored_p50_ms_max": max(r["stored_p50_ms"] or 0 for r in out.values()),
        "new_p50_ms_max": max(r["new_p50_ms"] or 0 for r in out.values()),
        "srv": srv,
    }
    gib = agg["store_gibps_sum"] * a.secs
    for k in ("meta", "mds", "mds_meta", "brick_meta"):
        if k in srv and gib:
            agg["%s_per_gib" % k] = round(srv[k] / gib, 1)
    return {"per_node": out, "agg": agg}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--kinds", default="fs_native,nixl_dyn,manifest_fs")
    ap.add_argument("--secs", type=float, default=60.0)
    ap.add_argument("--keys", type=int, default=32)
    ap.add_argument("--size-kb", type=int, default=1024)
    ap.add_argument("--align", type=int, default=1 << 20)
    ap.add_argument("--lookup-every-s", type=float, default=0.01)
    ap.add_argument(
        "--srvstats",
        default="none",
        choices=["none", "nfs", "ceph", "lattice", "gluster"],
    )
    a = ap.parse_args()
    logdir = os.path.join(LOGS, a.fs, "mixed")
    os.makedirs(logdir, exist_ok=True)
    res = {"args": vars(a)}
    for kind in a.kinds.split(","):
        res[kind] = run(kind, a, logdir)
        print("MIXED", kind, json.dumps(res[kind]["agg"]), flush=True)
    # one file per adapter order: repeated blocks do not overwrite each other
    with open(os.path.join(logdir, "mixed_%s.json" % a.kinds.replace(",", "-")), "w") as f:
        json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
