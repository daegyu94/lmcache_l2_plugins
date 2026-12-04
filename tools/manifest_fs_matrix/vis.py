# SPDX-License-Identifier: Apache-2.0
"""Time-to-visible of keys stored on another host, for long-lived readers.

A reader on n3 (another host than n1) first looks the keys up (misses, as a
server that asks before anyone stored them), then n1 stores them; the driver
polls the reader's lookups until every key hits. Repeated with fresh keys.
This is what a second server sees of a prefix the first one just computed.

usage: vis.py --fs NAME [--kinds ...] [--reps 10] [--keys 32] [--size-kb 1024]
"""

# Standard
import argparse
import json
import os
import statistics
import subprocess
import time

# Third Party
from perf import adapter
from settings import HERE, LOGS, MNT, PY, on


class Agent:
    def __init__(self, node: int, log: str) -> None:
        self.p = subprocess.Popen(
            [
                os.path.join(HERE, "nx.sh"),
                str(node),
                PY,
                "-u",
                os.path.join(HERE, "l2_agent.py"),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=open(log, "w"),
            text=True,
        )

    def call(self, cmd: str, **kw) -> dict:
        self.p.stdin.write(json.dumps({"cmd": cmd, **kw}) + "\n")
        self.p.stdin.flush()
        while True:
            line = self.p.stdout.readline()
            if not line:
                raise RuntimeError("agent exited during %s" % cmd)
            try:
                out = json.loads(line)
            except ValueError:
                continue  # library output on stdout
            if "exc" in out:
                raise RuntimeError("%s: %s" % (cmd, out["exc"]))
            return out

    def close(self) -> None:
        try:
            self.call("close")
        except (RuntimeError, BrokenPipeError):
            pass
        self.p.wait(60)


def wait_dir(i: int, path: str) -> None:
    for _ in range(300):
        if subprocess.run(on(i, ["test", "-d", path])).returncode == 0:
            return
        time.sleep(0.1)
    raise AssertionError("%s not visible on n%d" % (path, i))


def one(kind: str, a, logdir: str) -> dict:
    ns = "vis_%s_%d" % (kind, int(time.time() * 1000))
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in (1, 3):
        wait_dir(i, os.path.join(MNT + "/n%d" % i, ns))
    size = a.size_kb * 1024
    cfg_w = adapter(kind, 1, ns, 8.0)
    cfg_r = adapter(kind, 3, ns, 8.0)
    if kind not in (
        "manifest_fs",
    ):  # file-per-key adapters: the reader reads n1's tree
        key = "base_path" if "base_path" in cfg_r else None
        if key:
            cfg_r[key] = cfg_w[key].replace(MNT + "/n1/", MNT + "/n3/")
        else:
            cfg_r["backend_params"]["file_path"] = cfg_w["backend_params"][
                "file_path"
            ].replace(MNT + "/n1/", MNT + "/n3/")
    w = Agent(1, os.path.join(logdir, "%s_w.log" % ns))
    r = Agent(3, os.path.join(logdir, "%s_r.log" % ns))
    out = {"reps": []}
    try:
        w.call("open", cfg=cfg_w, size=size, keys=a.keys, align=a.align)
        r.call("open", cfg=cfg_r, size=size, keys=a.keys, align=a.align)
        for rep in range(a.reps):
            off = (rep + 1) * 100000
            first = r.call("lookup", off=off, n=a.keys)  # misses, cached as such
            st = w.call("store", off=off, n=a.keys)
            t0 = time.monotonic()
            polls, hit = 0, 0
            while time.monotonic() - t0 < a.timeout:
                got = r.call("lookup", off=off, n=a.keys)
                polls += 1
                hit = got["hit"]
                if hit == a.keys:
                    break
                time.sleep(a.poll_s)
            vis = time.monotonic() - t0
            out["reps"].append(
                {
                    "first_hit": first["hit"],
                    "store_ok": st["ok"],
                    "visible_s": round(vis, 3),
                    "all_hit": hit == a.keys,
                    "hit": hit,
                    "polls": polls,
                    "lookup_ms": round(got["s"] * 1000, 3),
                }
            )
            print(kind, json.dumps(out["reps"][-1]), flush=True)
    finally:
        w.close()
        r.close()
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])
    vs = [x["visible_s"] for x in out["reps"] if x["all_hit"]]
    out["visible_s_med"] = statistics.median(vs) if vs else None
    out["visible_s_max"] = max(vs) if vs else None
    out["never_visible"] = sum(1 for x in out["reps"] if not x["all_hit"])
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--kinds", default="fs_native,manifest_fs,nixl_dyn")
    ap.add_argument("--reps", type=int, default=10)
    ap.add_argument("--keys", type=int, default=32)
    ap.add_argument("--size-kb", type=int, default=1024)
    ap.add_argument("--align", type=int, default=1 << 20)
    ap.add_argument("--timeout", type=float, default=90.0)
    ap.add_argument("--poll-s", type=float, default=0.02)
    a = ap.parse_args()
    logdir = os.path.join(LOGS, a.fs, "vis")
    os.makedirs(logdir, exist_ok=True)
    res = {}
    for kind in a.kinds.split(","):
        res[kind] = one(kind, a, logdir)
        print(
            "VIS",
            kind,
            json.dumps({k: v for k, v in res[kind].items() if k != "reps"}),
            flush=True,
        )
    with open(os.path.join(logdir, "vis.json"), "w") as f:
        json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
