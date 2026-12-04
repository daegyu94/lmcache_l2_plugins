"""GC pauses of the manifest_fs engine on one host: one pool per process, four
processes on one local root (each indexes its own pool and the three others,
as on the cluster), 64 KiB objects, every process filling at once. Prints one
JSON line per process: store latency and CPython GC pauses (l2_agent.fill).

usage: gc_local.py ROOT ENTRIES_PER_POOL   (PYTHONPATH selects the engine)
"""

import json
import os
import subprocess
import sys

if len(sys.argv) == 4:  # child: one pool
    import l2_agent
    import perf

    root, entries, i = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    cfg = perf.adapter("manifest_fs", 1, "x", entries * 64 / (1 << 20) * 1.25 + 2, pool_size=200_000)
    cfg = json.loads(json.dumps(cfg).replace(cfg["adapter_params"]["root"], root))
    cfg["adapter_params"]["pool_id"] = "n%d" % i
    nd = l2_agent.Node()
    n, workers = 32, 4
    nd.open(cfg=cfg, size=64 << 10, keys=2 * n * workers, align=4096)
    nd.prep(n=n, workers=workers)
    r = nd.fill(own_off=i * 10_000_000, batches=entries // n)
    r.pop("ok")
    r["rss_mib"] = nd.rss()["rss_mib"]
    print("GCL", i, json.dumps(r), flush=True)
    os._exit(0)

root, entries = sys.argv[1], sys.argv[2]
os.makedirs(root, exist_ok=True)
ps = [subprocess.Popen([sys.executable, __file__, root, entries, str(i)]) for i in (1, 2, 3, 4)]
sys.exit(max(p.wait() for p in ps))
