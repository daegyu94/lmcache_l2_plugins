"""Recovery and manifest-following cost by entries, on one host.

Four pools in four processes on one local root (each indexes its own pool
and the three others), 4 KiB objects. Each process fills its pool; then
process 1 waits until every pool is filled and visible, measures 30 s of
idle CPU (following the other manifests), closes its pool, reopens it, and
times: reopen (own log replay) and until a sample of every pool's keys is
visible again. Prints one JSON line (REC). PYTHONPATH selects the engine.

usage: rec_local.py ROOT ENTRIES_PER_POOL
"""

import json
import os
import random
import resource
import subprocess
import sys
import time

N, W = 64, 4  # keys per batch, store workers


def cpu():
    ru = resource.getrusage(resource.RUSAGE_SELF)
    return ru.ru_utime + ru.ru_stime


def child(root, entries, i):
    import l2_agent
    import perf

    cfg = perf.adapter("manifest_fs", 1, "x", entries * 4 / (1 << 20) * 1.3 + 2, pool_size=200_000)
    cfg = json.loads(json.dumps(cfg).replace(cfg["adapter_params"]["root"], root))
    cfg["adapter_params"]["pool_id"] = "n%d" % i
    nd = l2_agent.Node()
    nd.open(cfg=cfg, size=4096, keys=2 * N * W, align=4096)
    nd.prep(n=N, workers=W)
    batches = entries // N
    r = nd.fill(own_off=i * 10_000_000, batches=batches)
    open(os.path.join(root, "filled.%d" % i), "w").close()
    if i != 1:
        while not os.path.exists(os.path.join(root, "done")):
            time.sleep(0.5)
        os._exit(0)
    while sum(os.path.exists(os.path.join(root, "filled.%d" % j)) for j in (1, 2, 3, 4)) < 4:
        time.sleep(0.5)
    rng = random.Random(0)
    probe = [j * 10_000_000 + (batches - 1) * N for j in (1, 2, 3, 4)]
    probe += [j * 10_000_000 + rng.randrange(batches) * N for j in (1, 2, 3, 4) for _ in range(16)]
    rdy = nd.ready(offs=probe, timeout=1800)
    out = {"entries_per_pool": entries, "fill_s": r["s"], "visible_after_fill_s": rdy["s"],
           "missing_after_fill": rdy["missing"], "rss_mib": nd.rss()["rss_mib"]}
    pdir = os.path.join(root, "pools", "n1")
    out["log_mib"] = round(sum(os.path.getsize(os.path.join(pdir, f)) for f in os.listdir(pdir)
                               if f.startswith("log.")) / (1 << 20), 2)
    c0 = cpu()
    time.sleep(30)
    out["idle_cpu_pct"] = round(100 * (cpu() - c0) / 30, 2)
    nd.close()
    t = time.monotonic()
    nd2 = l2_agent.Node()
    nd2.open(cfg=cfg, size=4096, keys=2 * N * W, align=4096)
    out["reopen_s"] = round(time.monotonic() - t, 2)
    nd2.prep(n=N, workers=W)
    rdy = nd2.ready(offs=probe, timeout=1800)
    out["restart_to_all_visible_s"] = round(time.monotonic() - t, 2)
    out["missing_after_restart"] = rdy["missing"]
    out["rss_after_restart_mib"] = nd2.rss()["rss_mib"]
    open(os.path.join(root, "done"), "w").close()
    print("REC", json.dumps(out), flush=True)
    nd2.close()
    os._exit(0)


if __name__ == "__main__":
    if len(sys.argv) == 4:
        child(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]))
    root, entries = sys.argv[1], sys.argv[2]
    os.makedirs(root, exist_ok=True)
    ps = [subprocess.Popen([sys.executable, __file__, root, entries, str(i)]) for i in (1, 2, 3, 4)]
    sys.exit(max(p.wait() for p in ps))
