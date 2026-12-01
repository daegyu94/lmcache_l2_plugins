# SPDX-License-Identifier: Apache-2.0
"""manifest_fs sensitivity to its refresh periods (refresh_ms, the periodic
tail of every peer's log; miss_refresh_ms, the refresh a lookup miss
requests, 0 = off).

Per setting: (1) idle cost: four instances, each pool holding 1 GiB, idle for
--idle-s; the server counters and the instances' CPU over that window;
(2) time-to-visible, vis.py's measurement (a reader on n3 polls every 20 ms
for keys n1 just stored).

usage: refresh_exp.py --fs NAME --srvstats ceph [--settings 200:20,...]
"""

# Standard
import argparse
import json
import os
import subprocess
import time

# Third Party
from mixed import NODES, SPAN
from perf import adapter, ops_delta, srv_ops
from settings import LOGS, MNT
import vis
from vis import Agent, wait_dir


def idle(a, logdir: str) -> dict:
    ns = "idle_%d" % int(time.time() * 1000)
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in NODES:
        wait_dir(i, os.path.join(MNT + "/n%d" % i, ns))
    base = adapter("manifest_fs", 1, ns, 8.0)
    agents = {}
    try:
        for i in NODES:
            cfg = json.loads(json.dumps(base).replace(MNT + "/n1/", MNT + "/n%d/" % i))
            cfg["adapter_params"]["pool_id"] = "n%d" % i
            agents[i] = Agent(i, os.path.join(logdir, "%s_n%d.log" % (ns, i)))
            agents[i].call("open", cfg=cfg, size=4 << 20, keys=128, align=a.align)
            agents[i].call("prep", n=32, workers=2)
            agents[i].call("preload", own_off=i * SPAN, batches=8)
        time.sleep(5)  # peers indexed
        c0 = {i: agents[i].call("cpu")["cpu_s"] for i in NODES}
        s0 = srv_ops(a.srvstats)
        time.sleep(a.idle_s)
        srv = ops_delta(s0, srv_ops(a.srvstats))
        cpu = sum(agents[i].call("cpu")["cpu_s"] - c0[i] for i in NODES)
        return {"srv_per_s": {k: round(v / a.idle_s, 1) for k, v in srv.items()},
                "cpu_cores_per_node": round(cpu / a.idle_s / len(NODES), 4)}
    finally:
        for ag in agents.values():
            ag.close()
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--srvstats", default="none", choices=["none", "nfs", "ceph", "lattice", "gluster"])
    ap.add_argument("--settings", default="50:20,200:20,1000:20,5000:20,200:0,1000:0,5000:0")
    ap.add_argument("--idle-s", type=float, default=30.0)
    ap.add_argument("--align", type=int, default=1 << 20)
    ap.add_argument("--reps", type=int, default=10)
    a = ap.parse_args()
    logdir = os.path.join(LOGS, a.fs, "refresh")
    os.makedirs(logdir, exist_ok=True)
    res = []
    for st in a.settings.split(","):
        r_ms, m_ms = st.split(":")
        os.environ["MFS_REFRESH_MS"], os.environ["MFS_MISS_REFRESH_MS"] = r_ms, m_ms
        out = {"refresh_ms": int(r_ms), "miss_refresh_ms": int(m_ms)}
        try:
            out["idle"] = idle(a, logdir)
            va = argparse.Namespace(reps=a.reps, keys=32, size_kb=1024, align=a.align,
                                    timeout=30.0, poll_s=0.02)
            v = vis.one("manifest_fs", va, logdir)
            out["vis"] = {k: v[k] for k in ("visible_s_med", "visible_s_max", "never_visible")}
        except Exception as e:  # noqa: BLE001 - a failed setting is a result
            out["failed"] = repr(e)[:400]
        res.append(out)
        print("REFRESH", json.dumps(out), flush=True)
        with open(os.path.join(logdir, "refresh.json"), "w") as f:
            json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
