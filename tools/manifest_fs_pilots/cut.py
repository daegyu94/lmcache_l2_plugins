# SPDX-License-Identifier: Apache-2.0
"""A pool on an NFS mount whose server stops answering for --cut s: when do loads and
stores return, and is everything acknowledged still right afterwards?"""
import json, os, subprocess, sys, threading, time, uuid
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.native import OwnerPool
M, CUT = sys.argv[1], 15.0; root = f"{M}/cut_{uuid.uuid4().hex[:8]}"; os.makedirs(root)
rule = ["-p", "tcp", "-d", os.environ["NFS_SERVER"], "--dport", "2049", "-j", "DROP"]
pool = OwnerPool(root, "a", 512 << 20, 2, 4, True); native.setup(); hashes = {}
def item(i):
    k = f"m@0@0@{i:032x}"; return (native.key_hash(k), k, memoryview(bytearray((i % 251 + 1).to_bytes(1, "little") * (1 << 20))), 7)
acked, ev, t0 = {}, [], time.perf_counter(); stop = threading.Event()
def storer():
    i = 0
    while not stop.is_set():
        i += 1; t = time.perf_counter(); it = item(i)
        try: ok = pool.store([it])[1]
        except Exception as e: ok = repr(e)[:60]
        if ok is True: acked[i] = it[0]
        ev.append(("store", t - t0, time.perf_counter() - t, ok)); time.sleep(.05)
def loader():
    dst = memoryview(bytearray(1 << 20))
    import mmap; mm = mmap.mmap(-1, 1 << 20); dst = memoryview(mm)
    while not stop.is_set():
        ks = list(acked); 
        if not ks: time.sleep(.01); continue
        i = ks[int(time.time() * 1e6) % len(ks)]; e = pool.lookup(acked[i]); t = time.perf_counter()
        if e is None: continue
        r = pool.read(acked[i], e, dst, 7); wrong = r is None and bytes(dst[:64]) != bytes([i % 251 + 1]) * 64
        ev.append(("load", t - t0, time.perf_counter() - t, "WRONG" if wrong else r or True)); time.sleep(.02)
T = [threading.Thread(target=f, daemon=True) for f in (storer, loader)]; [t.start() for t in T]; time.sleep(3)
c0 = time.perf_counter() - t0
subprocess.run(["sudo", "iptables", "-I", "OUTPUT", *rule], check=True)
try: time.sleep(CUT)
finally: subprocess.run(["sudo", "iptables", "-D", "OUTPUT", *rule], check=True)
c1 = time.perf_counter() - t0; time.sleep(12); stop.set(); [t.join(20) for t in T]
out = {"mount": M, "cut_s": round(c1 - c0, 1), "stuck_threads": sum(t.is_alive() for t in T)}
for k in ("load", "store"):
    x = [e for e in ev if e[0] == k and e[1] + e[2] > c0 and e[1] < c1]
    f = [e for e in x if e[3] is not True]
    out[k] = {"longest_s": round(max(e[2] for e in x), 1), "returned_as_failure_during_cut": len([e for e in f if e[1] + e[2] < c1]), "reasons": sorted({str(e[3]) for e in f})[:4], "first_ok_after_s": round(min((e[1] + e[2] for e in ev if e[0] == k and e[3] is True and e[1] + e[2] > c1), default=float("nan")) - c1, 1)}
try: pool.close()
except Exception as e: out["close"] = repr(e)[:80]
p2 = OwnerPool(root, "a", 512 << 20, 2, 4, True); import mmap; mm = memoryview(mmap.mmap(-1, 1 << 20)); lost = wrong = 0
for i, h in acked.items():
    e = p2.lookup(h)
    if e is None: lost += 1; continue
    r = p2.read(h, e, mm, 7)
    lost += r is not None; wrong += r is None and bytes(mm) != bytes([i % 251 + 1]) * (1 << 20)
p2.close(); out.update(acked=len(acked), lost_after_reopen=lost, wrong=wrong + sum(e[3] == "WRONG" for e in ev)); print(json.dumps(out))
