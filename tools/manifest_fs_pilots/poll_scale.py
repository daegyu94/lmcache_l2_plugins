# SPDX-License-Identifier: Apache-2.0
"""NFS operations one reader issues to follow N writer pools, over the real network.

Writers use mount W, the reader mount R (nosharecache, so its own caches).
Cases: idle = nobody stores, no lookups; busy = the fleet stores --rate objects/s in
total and the reader looks up an absent key every ms (each miss asks for a refresh).
"merged" follows ONE pool carrying the same total rate: the reader's cost if somebody
published one merged index (publisher not built; its own cost is the N-pool row).
"""
import argparse, hashlib, json, os, resource, statistics as st, sys, threading, time, uuid
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tests/manifest_fs"))
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.native import OwnerPool, PeerSet
a = argparse.ArgumentParser(); a.add_argument("--n", default="4,8,16,32,64"); a.add_argument("--rate", type=float, default=100); a.add_argument("--secs", type=float, default=4)
a = a.parse_args(); W, R = os.environ["WRITER_MNT"], os.environ["READER_MNT"]
native.setup(); native.module().testing_set_constant("MAX_PEERS", 256) if hasattr(native, "module") else None

def ops():
    out, cur = {}, False
    for line in open("/proc/self/mountstats"):
        if line.startswith("device "): cur = f" {R} " in line
        elif cur and line.startswith("\t") and ":" in line:
            k, v = line.strip().split(":", 1); v = v.split()
            if k.isupper() and len(v) >= 8 and v[0].isdigit(): out[k] = int(v[0])
    return out
cpu = lambda: sum(resource.getrusage(resource.RUSAGE_SELF)[:2])

def run(npools, label):
    ns = "ps_" + uuid.uuid4().hex[:8]; os.makedirs(f"{W}/{ns}"); pools = []
    try:
        pools = [OwnerPool(f"{W}/{ns}", f"w{i}", 64 << 20, 1, 2, False) for i in range(npools)]
        body = memoryview(bytearray(os.urandom(8192)))
        def put(i):
            key = f"m@0@0@{uuid.uuid4().hex}"; kh = hashlib.sha256(key.encode()).digest()[:16]
            kh = native.key_hash(key) if hasattr(native, "key_hash") else kh
            assert pools[i % npools].store([(kh, key, body, 7)])[1]; return kh
        for i in range(npools): put(i)
        time.sleep(3.2)  # let attribute caches expire
        ps = PeerSet(f"{R}/{ns}", "reader", 0.2, nudge_s=0.02)
        t0 = time.time()
        while len([1 for p in ps._snapshot()]) < npools and time.time() - t0 < 20: time.sleep(0.05)
        time.sleep(1.5); res = {"case": label, "pools": npools}
        for mode in ("idle", "busy"):
            stop, vis = threading.Event(), []
            def writer():
                i, nxt = 0, time.perf_counter()
                while not stop.is_set():
                    kh = put(i); i += 1
                    if i % 10 == 0:
                        t = time.perf_counter()
                        while not ps.lookup(kh) and time.perf_counter() - t < 3: time.sleep(0.0005)
                        vis.append(time.perf_counter() - t); nxt = max(nxt, time.perf_counter())
                    nxt += 1 / a.rate; time.sleep(max(0, nxt - time.perf_counter()))
            def misser():
                while not stop.is_set(): ps.lookup(os.urandom(16)) or ps.nudge(); time.sleep(0.001)
            ts = [threading.Thread(target=f) for f in (writer, misser)] if mode == "busy" else []
            o, c, t = ops(), cpu(), time.perf_counter(); [x.start() for x in ts]
            time.sleep(a.secs); stop.set(); [x.join() for x in ts]
            d = time.perf_counter() - t; p = ops()
            res[mode] = {"ops_s": round(sum(p[k] - o[k] for k in p) / d), "top": {k: round((p[k] - o[k]) / d) for k in sorted(p, key=lambda k: o[k] - p[k])[:3] if p[k] > o[k]}, "cpu": round((cpu() - c) / d, 3)}
            if vis: vis.sort(); res[mode]["visible_ms"] = [round(st.median(vis) * 1e3, 1), round(vis[-1] * 1e3, 1), len(vis)]
        ps.close(); print(json.dumps(res), flush=True)
    finally:
        for p in pools: p.close()
        import shutil; shutil.rmtree(f"{W}/{ns}", ignore_errors=True)
for n in map(int, a.n.split(",")): run(n, "direct")
run(1, "merged")
