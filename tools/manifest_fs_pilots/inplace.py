# SPDX-License-Identifier: Apache-2.0
"""Can slots be reused IN PLACE under running remote readers without leases or pins?

A writer overwrites random slots of one file (mount W) and publishes (slot, key, checks)
after each write; readers (mount R, nosharecache) see the index --lag ms late, read the slot
with O_DIRECT and decide by four policies. Ground truth: every 4 KiB block carries its object's
id, so each read is right (all blocks the wanted object), torn (mixed) or other (another object).
 none    accept what was read            header  first block names the wanted key
 self    the object carries its own checksum (no name in it); accept if it matches
 bound   checksum in the index entry, over (slot, key, bytes): manifest_fs's rule
Reported: wrong objects accepted per policy, and 'lost': reads bound refuses = the hits a
lease would have saved; 'model' = 1-exp(-rate*(lag+read+write)/slots), an upper estimate (write_ms includes building the object).
"""
import argparse, bisect, json, math, mmap, os, random, struct, threading, time, xxhash
import numpy as np
a = argparse.ArgumentParser(); a.add_argument("--secs", type=float, default=6); a.add_argument("--slots", type=int, default=64); a.add_argument("--mib", type=int, default=4); a.add_argument("--lag", type=float, default=20); a.add_argument("--readers", type=int, default=6); a.add_argument("--writers", type=int, default=2); a.add_argument("--rate", type=float, default=0)
a = a.parse_args(); SZ = a.mib << 20; NB = SZ // 4096
name = f"inplace_{os.getpid()}"; W, R = (os.path.join(os.environ[k], name) for k in ("WRITER_MNT", "READER_MNT"))
buf = lambda: mmap.mmap(-1, SZ)
base = np.frombuffer(os.urandom(SZ), np.uint8).copy()
def fill(m, oid):
    v = np.frombuffer(m, np.uint8).reshape(NB, 4096); v[:] = base.reshape(NB, 4096); v[:, 16:24] = np.frombuffer(struct.pack("<Q", oid * 0x9E3779B97F4A7C15 % 2**64), np.uint8)
    ids = np.frombuffer(m, np.uint64).reshape(NB, 512); ids[:, 0] = oid; ids[0, 1] = 0
    ids[0, 1] = xxhash.xxh3_64_intdigest(m); return bound(m, oid)
def bound(m, oid): return xxhash.xxh3_128_digest(m, seed=oid)
def selfok(m, tmp):
    tmp[:] = m[:]; c = struct.unpack_from("<Q", tmp, 8)[0]; struct.pack_into("<Q", tmp, 8, 0); return xxhash.xxh3_64_intdigest(tmp) == c
fd = os.open(W, os.O_RDWR | os.O_CREAT | os.O_DIRECT, 0o644); hist = [([], []) for _ in range(a.slots)]; nid = [0]; lk = threading.Lock(); own = [threading.Lock() for _ in range(a.slots)]
def write(slot, m):
    with lk: nid[0] += 1; oid = nid[0]
    d = fill(m, oid); assert os.pwritev(fd, [m], slot * SZ) == SZ
    hist[slot][1].append((oid, d)); hist[slot][0].append(time.perf_counter())
m0 = buf(); [write(s, m0) for s in range(a.slots)]; time.sleep(a.lag / 1e3 + .1)
stop = threading.Event(); C = dict.fromkeys("reads right torn other none header self bound lost read_s writes write_s".split(), 0); cl = threading.Lock()
def writer():
    m, n, t0, ws = buf(), 0, time.perf_counter(), 0.0
    while not stop.is_set():
        s = random.randrange(a.slots)
        with own[s]: t = time.perf_counter(); write(s, m); ws += time.perf_counter() - t
        n += 1
        if a.rate: time.sleep(max(0, t0 + n * a.writers / a.rate - time.perf_counter()))
    with cl: C["writes"] += n; C["write_s"] += ws
def reader():
    f = os.open(R, os.O_RDONLY | os.O_DIRECT); m, tmp, c = buf(), buf(), dict.fromkeys(C, 0)
    while not stop.is_set():
        s = random.randrange(a.slots); ts, es = hist[s]; t = time.perf_counter()
        i = bisect.bisect_right(ts, t - a.lag / 1e3) - 1
        if i < 0: continue
        oid, d = es[i]; assert os.preadv(f, [m], s * SZ) == SZ; c["read_s"] += time.perf_counter() - t
        ids = np.frombuffer(m, np.uint64).reshape(NB, 512)[:, 0]; right = bool((ids == oid).all())
        c["reads"] += 1; c["right" if right else "other" if (ids == ids[0]).all() else "torn"] += 1
        b = bound(m, oid) == d; c["lost"] += not b
        if not right:
            c["none"] += 1; c["header"] += int(ids[0]) == oid; c["self"] += selfok(m, tmp); c["bound"] += b
        else: assert b
    with cl:
        for k in c: C[k] += c[k]
T = [threading.Thread(target=f) for f in [writer] * a.writers + [reader] * a.readers]; t0 = time.perf_counter(); [t.start() for t in T]; time.sleep(a.secs); stop.set(); [t.join() for t in T]; el = time.perf_counter() - t0
os.close(fd); os.unlink(W); r = C["writes"] / el; rs = C["read_s"] / max(1, C["reads"])
print(json.dumps({"slots": a.slots, "lag_ms": a.lag, "overwrites_s": round(r, 1), "read_ms": round(rs * 1e3, 1), "write_ms": round(1e3 * C["write_s"] / max(1, C["writes"]), 1), "reads": C["reads"], "torn": C["torn"], "other": C["other"], "wrong_accepted": {k: C[k] for k in ("none", "header", "self", "bound")}, "lost_pct": round(100 * C["lost"] / C["reads"], 3), "model_pct": round(100 * (1 - math.exp(-r * (a.lag / 1e3 + rs + C['write_s'] / max(1, C['writes'])) / a.slots)), 3)}), flush=True)
