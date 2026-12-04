# SPDX-License-Identifier: Apache-2.0
"""Hits after restart: what each adapter still serves of its own keys.

Per adapter: every instance stores ``--batches`` batches of ``--keys`` objects
with known content (l2_agent put), checks they hit and load correctly, then
n1 closes and reopens its adapter (as capsweep does); we report the time to
reopen and the fraction of n1's own batches that hit and load byte-exactly
right after the reopen. nixl_store pool mode keeps its index in process memory.

usage: poolcap.py --fs NAME [--kinds ...] [--size-kb 8192] [--keys 16] [--batches 4]
       poolcap.py tag PREFIX   (stdin: ratio.py output; prints compact PREFIX lines)
"""

# Standard
import argparse
import json
import os
import subprocess
import sys
import time

# Third Party
from mixed import NODES, SPAN
from perf import adapter
from settings import LOGS, MNT
from vis import Agent, wait_dir


def tag(prefix: str) -> None:
    """RATIO lines of ratio.py --allow-miss -> one short line per cell."""
    keep = ("hit", "hit_own", "hit_other", "load_gibps", "store_gibps", "ready_missing", "failed")
    for ln in sys.stdin:
        if ln.startswith("RATIO "):
            _, kind, frac, block, js = ln.split(" ", 4)
            r = json.loads(js)
            print(prefix, kind, frac, json.dumps({k: r[k] for k in keep if k in r}), flush=True)


def cfg_of(kind: str, i: int, ns: str, a) -> dict:
    cfg = adapter(kind, 1, ns, a.cap_gb, pool_size=a.nixl_pool_size)
    cfg = json.loads(json.dumps(cfg).replace(MNT + "/n1/", MNT + "/n%d/" % i))
    if kind == "manifest_fs":
        cfg["adapter_params"]["pool_id"] = "n%d" % i
    if kind == "nixl_pool":  # one process per pool: a directory of its own (as ratio.py)
        own = "%s/n1/%s/nixl_pool_own_n%d" % (MNT, ns, i)
        os.makedirs(own, exist_ok=True)
        wait_dir(i, own.replace(MNT + "/n1/", MNT + "/n%d/" % i))
        cfg["backend_params"]["file_path"] = own.replace(MNT + "/n1/", MNT + "/n%d/" % i)
    return cfg


def check_all(ag: Agent, offs: list, keys: int) -> dict:
    c = {"keys": 0, "hit": 0, "ok": 0, "wrong": 0, "load_miss": 0}
    t = time.monotonic()
    for off in offs:
        r = ag.call("check", off=off, n=keys)
        c["keys"] += keys
        for k in ("hit", "ok", "wrong", "load_miss"):
            c[k] += len(r[k])
    c["s"] = round(time.monotonic() - t, 2)
    c["hit_frac"] = round(c["hit"] / c["keys"], 4)
    c["ok_frac"] = round(c["ok"] / c["keys"], 4)
    return c


def run(kind: str, a, logdir: str) -> dict:
    ns = "poolcap_%s_%d" % (kind, int(time.time() * 1000))
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in NODES:
        wait_dir(i, os.path.join(MNT + "/n%d" % i, ns))
    size, agents, out = a.size_kb * 1024, {}, {"kind": kind}
    cfgs = {i: cfg_of(kind, i, ns, a) for i in NODES}
    offs = {i: [i * SPAN + b * a.keys for b in range(a.batches)] for i in NODES}

    def start(i: int, label: str) -> float:
        agents[i] = Agent(i, os.path.join(logdir, "%s_%s_n%d.log" % (ns, label, i)))
        t = time.monotonic()
        agents[i].call("open", cfg=cfgs[i], size=size, keys=2 * a.keys, align=a.align)
        return time.monotonic() - t

    try:
        for i in NODES:
            start(i, "a")
        for i in NODES:
            out.setdefault("put_failed", 0)
            for off in offs[i]:
                out["put_failed"] += 0 if agents[i].call("put", off=off, n=a.keys)["ok"] else 1
        out["before"] = check_all(agents[1], offs[1], a.keys)
        agents.pop(1).close()
        out["reopen_s"] = round(start(1, "b"), 3)
        out["after"] = check_all(agents[1], offs[1], a.keys)
    finally:
        for ag in agents.values():
            ag.close()
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])
    return out


def main() -> None:
    if len(sys.argv) == 3 and sys.argv[1] == "tag":
        return tag(sys.argv[2])
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--kinds", default="fs_native,nixl_pool,manifest_fs")
    ap.add_argument("--size-kb", type=int, default=8192)
    ap.add_argument("--keys", type=int, default=16)
    ap.add_argument("--batches", type=int, default=4)
    ap.add_argument("--align", type=int, default=0, help="L1 alignment (default: the object size)")
    ap.add_argument("--cap-gb", type=float, default=64.0)
    ap.add_argument("--nixl-pool-size", type=int, default=2048)
    a = ap.parse_args()
    a.align = a.align or a.size_kb * 1024  # a NIXL pool page holds one object
    logdir = os.path.join(LOGS, a.fs, "poolcap")
    os.makedirs(logdir, exist_ok=True)
    res = []
    for kind in a.kinds.split(","):
        try:
            r = run(kind, a, logdir)
        except Exception as e:  # noqa: BLE001 - a failed adapter is a result
            r = {"kind": kind, "failed": repr(e)[:400]}
        res.append(r)
        print("PC restart", a.fs, kind, json.dumps(r), flush=True)
        with open(os.path.join(logdir, "poolcap.json"), "w") as f:
            json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
