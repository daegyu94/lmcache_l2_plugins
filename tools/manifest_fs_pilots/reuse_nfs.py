"""The engine over NFS: an owner stores through one mount, a reader process loads through
another (its own client state), while the pool is full. MODE is segment, object (a range is
overwritten two refreshes after its DEL), or nolag (one batch after it). The readers ask for
the newest 1.2 pools of objects, so also for those about to be overwritten. One JSON line."""
import argparse, json, multiprocessing as mp, os, random, shutil, sys, time
import mmap
import numpy as np
a = argparse.ArgumentParser(); a.add_argument("mode"); a.add_argument("--kib", type=int, default=4096); a.add_argument("--rate", type=float, default=100, help="objects/s stored; 0 is as fast as possible"); a.add_argument("--batch", type=int, default=8); a.add_argument("--cap", type=int, default=4096, help="MiB"); a.add_argument("--secs", type=float, default=8); a.add_argument("--readers", type=int, default=2); A = a.parse_args()
sys.path[:0] = [os.path.join(os.path.dirname(os.path.abspath(__file__)), "site-reuse"), os.environ["TESTS"]]
import diskfmt as fmt
from lmcache_l2_plugins.manifest_fs.native import OwnerPool, PeerSet
SZ = A.kib << 10; W, R = os.environ["WRITER_MNT"], os.environ["READER_MNT"]; sub = f"reuse_{os.getpid()}"; N = (A.cap << 20) // SZ
REFRESH = 0.05
def key(i): s = "m@0@0@%064x" % i; return fmt.key_hash(s), s
def reader(seed, head, stop, q):
    ps = PeerSet(os.path.join(R, sub), f"r{seed}", REFRESH); rng = random.Random(seed); buf = np.frombuffer(mmap.mmap(-1, SZ), np.uint64); mv = memoryview(buf).cast("B")
    c = dict(ok=0, wrong=0, absent=0, lost=0); lat = []; t0 = time.time()
    while not stop.is_set():
        i = head.value - rng.randrange(1, N * 6 // 5); k = key(i)[0]
        if not ps.lookup(k): c["absent"] += 1; time.sleep(0.0002); continue
        t = time.time(); r = ps.read(k, mv, 7); lat.append(time.time() - t)
        if r is not None: c["lost"] += 1
        elif (buf == i).all(): c["ok"] += 1
        else: c["wrong"] += 1
    c["secs"] = time.time() - t0; ps.close(); q.put((c, lat))
def ops():
    out, on = {}, False
    for l in open("/proc/self/mountstats"):
        if l.startswith("device "): on = f" {W} " in l
        elif on and l.startswith("\t") and ":" in l:
            k, v = l.split(":", 1); v = v.split()
            if k.strip() in ("READ", "WRITE", "OPEN", "OPEN_NOATTR", "CLOSE", "GETATTR", "COMMIT", "REMOVE", "SETATTR", "ALLOCATE", "LOOKUP", "ACCESS"): out[k.strip()] = int(v[0])
    return out
def main():
    root = os.path.join(W, sub); os.makedirs(root)
    try:
        pool = OwnerPool(root, "a", A.cap << 20, streams=8, object_reuse=A.mode != "segment", peer_lag_s=2 * REFRESH if A.mode == "object" else 0.0); bufs = [np.frombuffer(mmap.mmap(-1, SZ), np.uint64) for _ in range(A.batch)]; n = 1; head = mp.Value("q", 1); bad = 0
        def store():
            nonlocal n, bad
            for j, b in enumerate(bufs): b[:] = n + j
            its = [(*key(n + j), memoryview(b).cast("B"), 7) for j, b in enumerate(bufs)]; t = time.time(); bad += not pool.store(its)[1]; n += A.batch; head.value = n; return time.time() - t
        while n < 1.3 * N: store()
        stop, q = mp.Event(), mp.Queue(); ps = [mp.Process(target=reader, args=(s, head, stop, q)) for s in range(A.readers)]; [p.start() for p in ps]; time.sleep(1.0)
        o0, s0, n0, t0, lat = ops(), pool.status(), n, time.time(), []
        while time.time() - t0 < A.secs:
            if A.rate: time.sleep(max(0, t0 + (n - n0) / A.rate - time.time()))
            lat.append(store())
        dt = time.time() - t0; o1, s1 = ops(), pool.status(); live = s1["objects"]; stop.set(); res = [q.get(timeout=30) for _ in ps]; [p.join() for p in ps]; pool.close()
        c = {k: sum(r[0][k] for r in res) for k in ("ok", "wrong", "absent", "lost")}; rl = [x for r in res for x in r[1]]; done = n - n0; p = lambda v, x: round(1e3 * float(np.percentile(v, x)), 2) if v else None
        print(json.dumps(dict(mode=A.mode, kib=A.kib, rate=A.rate, stored_per_s=round(done / dt, 1), MBps=round(done * SZ / dt / 1e6), store_p50=p(lat, 50), store_p99=p(lat, 99), store_failed=bad, **c, lost_pct=round(100 * c["lost"] / max(1, c["lost"] + c["ok"]), 3), absent_pct=round(100 * c["absent"] / max(1, sum(c.values())), 1), read_p50=p(rl, 50), read_p99=p(rl, 99), live_pct=round(100 * live / N, 1), dropped=s1["dropped_segments"] - s0["dropped_segments"], reused=s1["reused_slots"] - s0["reused_slots"], ops_per_store={k: round((o1[k] - o0.get(k, 0)) / (done / A.batch), 2) for k in o1 if o1[k] - o0.get(k, 0)})), flush=True)
    finally: shutil.rmtree(root, ignore_errors=True)
main()
