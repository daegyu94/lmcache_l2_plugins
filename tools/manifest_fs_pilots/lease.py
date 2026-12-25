# SPDX-License-Identifier: Apache-2.0
"""Is a pin (a read lease) sufficient, once the reader's path to storage stalls?

Slots are overwritten in place. Before each read the reader takes a lease on the slot
(an ideal lease service: in process, free, always reachable) and the writer never
overwrites a slot whose lease has not expired. The reader's mount uses its own server
address, which is cut for --cut s, several times; the writer's is not. Every read is
judged by four rules at once:
 pin        accept when the read returns (the lease was held when it started)
 pin+clock  accept if the lease is still valid after the copy (the careful client)
 bytes      no lease considered: accept if the copy matches the digest in the index
 truth      each 4 KiB block carries its object's number
--no-lease lets the writer ignore leases: what `bytes` alone gives.
"""
import argparse, json, mmap, os, random, struct, subprocess, threading, time, xxhash
import numpy as np
a = argparse.ArgumentParser(); a.add_argument("--slots", type=int, default=64); a.add_argument("--ttl", type=float, default=2); a.add_argument("--cut", type=float, default=6); a.add_argument("--cuts", type=int, default=3); a.add_argument("--gap", type=float, default=5); a.add_argument("--readers", type=int, default=16); a.add_argument("--no-lease", action="store_true"); a = a.parse_args()
SZ, NB, now = 4 << 20, 1024, time.monotonic; n = f"lease_{os.getpid()}"; W, R = (os.path.join(os.environ[k], n) for k in ("WRITER_MNT", "READER_MNT"))
base = np.frombuffer(os.urandom(SZ), np.uint8).copy(); fd = os.open(W, os.O_RDWR | os.O_CREAT | os.O_DIRECT); idx = [None] * a.slots; until = [0.0] * a.slots; busy = [False] * a.slots; L = [threading.Lock() for _ in idx]; nid = iter(range(1, 1 << 40)); C = {}; cl = threading.Lock(); stop = threading.Event(); blocked = [0, 0]
def write(s, m):
    o = next(nid); v = np.frombuffer(m, np.uint8); v[:] = base; np.frombuffer(m, np.uint64).reshape(NB, 512)[:, 0] = o; d = xxhash.xxh3_128_digest(m, seed=o); assert os.pwritev(fd, [m], s * SZ) == SZ; idx[s] = (o, d)
def writer():
    m = mmap.mmap(-1, SZ)
    while not stop.is_set():
        s = random.randrange(a.slots)
        with L[s]:
            blocked[0] += 1
            if busy[s] or (not a.no_lease and until[s] > now()): blocked[1] += 1; continue
            busy[s] = True
        try: write(s, m)
        finally: busy[s] = False
def reader():
    f = os.open(R, os.O_RDONLY | os.O_DIRECT); m = mmap.mmap(-1, SZ); c = dict.fromkeys("reads stalled bad pin_wrong clock_wrong bytes_wrong clock_lost bytes_lost".split(), 0)
    while not stop.is_set():
        s = random.randrange(a.slots)
        with L[s]:
            if busy[s] and not a.no_lease: continue
            o, d = idx[s]; t = now(); end = t + a.ttl; until[s] = max(until[s], end)
        assert os.preadv(f, [m], s * SZ) == SZ; t1 = now(); ok = bool((np.frombuffer(m, np.uint64).reshape(NB, 512)[:, 0] == o).all()); b = xxhash.xxh3_128_digest(m, seed=o) == d
        c["reads"] += 1; c["stalled"] += t1 - t > a.ttl; c["bad"] += not ok; c["pin_wrong"] += not ok; c["clock_wrong"] += (not ok) and t1 < end; c["bytes_wrong"] += (not ok) and b; c["clock_lost"] += ok and t1 >= end; c["bytes_lost"] += ok and not b
        time.sleep(.02)
    with cl:
        for k, v in c.items(): C[k] = C.get(k, 0) + v
m0 = mmap.mmap(-1, SZ); [write(s, m0) for s in range(a.slots)]; time.sleep(.2); T = [threading.Thread(target=f, daemon=True) for f in [writer] * 2 + [reader] * a.readers]; [t.start() for t in T]
rule = ["OUTPUT", "-p", "tcp", "-d", os.environ["READER_SERVER"], "--dport", "2049", "-j", "DROP"]
for _ in range(a.cuts):
    time.sleep(a.gap); subprocess.run(["sudo", "iptables", "-I", *rule], check=True)
    try: time.sleep(a.cut)
    finally: subprocess.run(["sudo", "iptables", "-D", *rule], check=True)
time.sleep(a.gap + 3); stop.set(); [t.join(30) for t in T]; os.close(fd); os.unlink(W)
print(json.dumps({"writer_honours_leases": not a.no_lease, "ttl_s": a.ttl, "cut_s": a.cut, "cuts": a.cuts, **C, "writes": blocked[0] - blocked[1], "stuck": sum(t.is_alive() for t in T), "writes_refused_pct": round(100 * blocked[1] / max(1, blocked[0]), 1)}))
