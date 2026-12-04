# SPDX-License-Identifier: Apache-2.0
"""Soak: four manifest_fs instances, 50 % stores for --minutes, with a small
capacity so segments drop and logs rotate all the time. Every minute: fleet
GiB/s, errors, and each instance's RSS, open fds and threads.

usage: soak.py --fs NAME [--minutes 45] [--cap-gb 16]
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
from perf import adapter
from settings import LOGS, MNT
from vis import Agent, wait_dir


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--minutes", type=int, default=45)
    ap.add_argument("--cap-gb", type=float, default=16.0)
    ap.add_argument("--align", type=int, default=4 << 20)
    a = ap.parse_args()
    logdir = os.path.join(LOGS, a.fs, "soak")
    os.makedirs(logdir, exist_ok=True)
    ns = "soak_%d" % int(time.time() * 1000)
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in NODES:
        wait_dir(i, os.path.join(MNT + "/n%d" % i, ns))
    base = adapter("manifest_fs", 1, ns, a.cap_gb)
    agents, rows = {}, []

    def each(fn):
        res, errs = {}, []

        def one(i):
            try:
                res[i] = fn(i)
            except Exception as e:  # noqa: BLE001
                errs.append("n%d: %r" % (i, e))

        ts = [threading.Thread(target=one, args=(i,)) for i in NODES]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        if errs:
            raise RuntimeError("; ".join(errs))
        return res

    try:
        for i in NODES:
            cfg = json.loads(json.dumps(base).replace(MNT + "/n1/", MNT + "/n%d/" % i))
            cfg["adapter_params"]["pool_id"] = "n%d" % i
            agents[i] = Agent(i, os.path.join(logdir, "%s_n%d.log" % (ns, i)))
            agents[i].call("open", cfg=cfg, size=4 << 20, keys=128, align=a.align)
        each(lambda i: agents[i].call("prep", n=32, workers=2))
        pre = each(lambda i: agents[i].call("preload", own_off=i * SPAN, batches=8))
        read_offs = sorted(o for r in pre.values() for o in r["ok"])
        for m in range(a.minutes):
            start = time.time() + 1.0
            out = each(lambda i: agents[i].call(
                "ratio", read_offs=read_offs, new_off=i * SPAN + SPAN // 2 + m * 20000,
                secs=55.0, store_frac=0.5, start_at=start, seed=m * 10 + i))
            mem = each(lambda i: agents[i].call("rss"))
            row = {
                "minute": m,
                "gibps": round(sum(r["store_bytes"] + r["load_bytes"] for r in out.values()) / 55 / (1 << 30), 3),
                "hit": round(sum(r["counts"]["loaded"] for r in out.values())
                             / max(1, sum(r["counts"]["keys_asked"] for r in out.values())), 4),
                "store_fail": sum(r["counts"]["store_fail"] for r in out.values()),
                "errors": sum(len(r["errors"]) for r in out.values()),
                "stuck": sum(r["stuck_workers"] for r in out.values()),
                "rss_mib": {i: round(v["rss_mib"]) for i, v in mem.items()},
                "fds": {i: v["fds"] for i, v in mem.items()},
                "threads": {i: v["threads"] for i, v in mem.items()},
            }
            rows.append(row)
            print("SOAK", json.dumps(row), flush=True)
            with open(os.path.join(logdir, "soak.json"), "w") as f:
                json.dump(rows, f, indent=1)
    finally:
        for ag in agents.values():
            ag.close()
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])


if __name__ == "__main__":
    main()
