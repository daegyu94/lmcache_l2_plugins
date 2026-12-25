"""What does each way of protecting a reader cost, when slots are overwritten in place?

The owner runs on the storage host and overwrites random slots at a fixed rate; it streams
its index to the reader. The reader loads batches of objects over NFS under one protocol:
 none    copy, then compare with the digest in the index. Nobody is asked
 lock    shared NFS byte-range lock on each slot, held during the read; the owner skips locked slots
 file    lease record in a shared file (one write per batch), then re-read the slot generations;
         the owner retires the generation, then reads the lease file
 pin     RPC to the owner before the batch (takes pins) and after it (drops them)
 check   RPC to the owner after the batch: are these generations still in place?
 grace   the owner retires a slot --grace s before it overwrites it; the reader drops a copy
         that took longer. No message per read, but retired slots hold no usable object
Every 4 KiB block carries its generation, which gives the true answer.
"""
import argparse, collections, fcntl, json, mmap, os, random, socket, struct, subprocess, sys, threading, time
import numpy as np, xxhash
a = argparse.ArgumentParser(); a.add_argument("proto"); a.add_argument("--owner"); a.add_argument("--kib", type=int, default=4096); a.add_argument("--slots", type=int, default=512); a.add_argument("--rate", type=float, default=100); a.add_argument("--batch", type=int, default=8); a.add_argument("--threads", type=int, default=8); a.add_argument("--secs", type=float, default=8); a.add_argument("--grace", type=float, default=1); a.add_argument("--port", type=int, default=7719); a.add_argument("--dir", default="/srv/mfs-export"); A = a.parse_args()
SZ, NB, now, REC = A.kib << 10, A.kib // 4, time.monotonic, struct.Struct("<IQ16s"); P = A.proto
def recvn(s, n):
    b = b""
    while len(b) < n:
        c = s.recv(n - len(b))
        if not c: raise EOFError
        b += c
    return b
def lk(fd, how, s): fcntl.fcntl(fd, fcntl.F_OFD_SETLK, struct.pack("hhqqi4x", how, 0, s * SZ, SZ, 0))
def owner():
    os.umask(0)
    path = os.path.join(A.dir, "coord.dat"); fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC); gfd = os.open(path + ".gen", os.O_RDWR | os.O_CREAT | os.O_TRUNC); lfd = os.open(path + ".lease", os.O_RDWR | os.O_CREAT | os.O_TRUNC)
    os.ftruncate(fd, A.slots * SZ); os.ftruncate(gfd, (A.slots * 8 + 4095) // 4096 * 4096); os.ftruncate(lfd, A.threads * 4096)
    base = np.frombuffer(os.urandom(SZ), np.uint8); gen = [0] * A.slots; dig = [b""] * A.slots; pins = [0] * A.slots; busy = [False] * A.slots; L = threading.Lock(); nid = iter(range(1, 1 << 40)); st = collections.Counter(); stop = threading.Event(); feed = []
    def publish(s, g, d=b"\0" * 16):
        with L:
            for c in feed: c.sendall(REC.pack(s, g, d))
    def write(s, m):
        with L: g = next(nid)
        v = np.frombuffer(m, np.uint8); v[:] = base; np.frombuffer(m, np.uint64).reshape(NB, 512)[:, 0] = g; d = xxhash.xxh3_128_digest(m, seed=g); os.pwrite(fd, m, s * SZ); dig[s] = d; gen[s] = g; os.pwrite(gfd, struct.pack("<Q", g), s * 8); publish(s, g, d)
    def writer(k, n):
        m = mmap.mmap(-1, SZ); me = os.open(path, os.O_RDWR); q = collections.deque(); t = now()
        while not stop.is_set():
            t += n / A.rate; d = t - now()
            if d > 0: time.sleep(d)
            else: st["late"] += 1; t = now()
            s = random.randrange(A.slots)
            with L:
                if busy[s] or pins[s]: st["skipped"] += 1; continue
                busy[s] = True; g = gen[s]
                if P in ("pin", "check"): gen[s] = 0
            if P == "lock":
                try: lk(me, fcntl.F_WRLCK, s)
                except OSError: st["skipped"] += 1; busy[s] = False; continue
            if P == "file":
                os.pwrite(gfd, struct.pack("<Q", 0), s * 8); held = np.frombuffer(os.pread(lfd, A.threads * 4096, 0), np.uint64).reshape(A.threads, 512)[:, :A.batch]
                if (held == g).any(): os.pwrite(gfd, struct.pack("<Q", g), s * 8); st["skipped"] += 1; busy[s] = False; continue
            if P == "grace":
                publish(s, 0); q.append((now() + A.grace, s))
                if q[0][0] > now(): continue
                s = q.popleft()[1]
            elif P != "none": publish(s, 0)
            write(s, m); st["writes"] += 1
            if P == "lock": lk(me, fcntl.F_UNLCK, s)
            busy[s] = False
    def rpc(c):
        try:
            while True:
                op, n = struct.unpack("<BB", recvn(c, 2)); r = [struct.unpack_from("<IQ", b := recvn(c, 12)) for _ in range(n)]; ok = bytearray(n)
                with L:
                    for i, (s, g) in enumerate(r):
                        if op == 0 and gen[s] == g: pins[s] += 1; ok[i] = 1
                        elif op == 1: pins[s] -= 1
                        elif op == 2: ok[i] = gen[s] == g
                c.sendall(ok)
        except (EOFError, OSError): pass
    m = mmap.mmap(-1, SZ); [write(s, m) for s in range(A.slots)]
    srv = socket.create_server(("", A.port)); print("READY", flush=True); f = srv.accept()[0]; f.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); f.sendall(b"".join(REC.pack(s, gen[s], dig[s]) for s in range(A.slots))); feed.append(f)
    for _ in range(A.threads): c = srv.accept()[0]; c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); threading.Thread(target=rpc, args=(c,), daemon=True).start()
    T = [threading.Thread(target=writer, args=(k, 4), daemon=True) for k in range(4)]; t0 = now(); [t.start() for t in T]; time.sleep(A.secs); stop.set(); [t.join(5) for t in T]; st["writes_per_s"] = round(st["writes"] / (now() - t0)); print(json.dumps(st), flush=True); [os.unlink(path + x) for x in ("", ".gen", ".lease")]
def reader():
    addr, host, mnt = os.environ["OWNER_ADDR"], os.environ["OWNER_SSH"], os.environ["READER_MNT"]; path = mnt + "/coord.dat"
    ow = subprocess.Popen(["ssh", host, "PYTHONPATH=/tmp/coordsite", os.environ["OWNER_PY"], "/tmp/coord.py", *sys.argv[1:], "--owner", "1"], stdout=subprocess.PIPE, text=True); assert ow.stdout.readline().strip() == "READY"
    f = socket.create_connection((addr, A.port)); idx = [None] * A.slots; stop = threading.Event(); C = collections.Counter(); lat = []; co = []; cl = threading.Lock()
    def follow():
        try:
            while True: s, g, d = REC.unpack(recvn(f, REC.size)); idx[s] = (g, d) if g else None
        except (EOFError, OSError): pass
    cs = [socket.create_connection((addr, A.port)) for _ in range(A.threads)]; [c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1) for c in cs]; threading.Thread(target=follow, daemon=True).start(); time.sleep(.3)
    def ask(c, op, r): c.sendall(struct.pack("<BB", op, len(r)) + b"".join(struct.pack("<IQ", s, g) for s, g in r)); return recvn(c, len(r))
    def run(k):
        fd = os.open(path, os.O_RDONLY | os.O_DIRECT); lf = os.open(path, os.O_RDWR); gf = os.open(path + ".gen", os.O_RDONLY | os.O_DIRECT); le = os.open(path + ".lease", os.O_WRONLY | os.O_DIRECT); B = [mmap.mmap(-1, SZ) for _ in range(A.batch)]; lb = mmap.mmap(-1, 4096); gb = mmap.mmap(-1, (A.slots * 8 + 4095) // 4096 * 4096); c = collections.Counter(); l = []; o = []
        while not stop.is_set():
            r = []
            while len(r) < A.batch:
                s = random.randrange(A.slots); e = idx[s]
                if e and s not in [x[0] for x in r]: r.append((s, *e))
            sg = [(s, g) for s, g, _ in r]; ok = [True] * len(r); t0 = now(); x = 0.
            if P == "pin": ok = [bool(v) for v in ask(cs[k], 0, sg)]; x = now() - t0
            elif P == "lock":
                for i, (s, g) in enumerate(sg):
                    try: lk(lf, fcntl.F_RDLCK, s)
                    except OSError: ok[i] = False
                x = now() - t0
            elif P == "file":
                h = np.frombuffer(lb, np.uint64); h[:] = 0; h[:len(r)] = [g for _, g in sg]; os.pwritev(le, [lb], k * 4096); os.preadv(gf, [gb], 0); G = np.frombuffer(gb, np.uint64); ok = [int(G[s]) == g for s, g in sg]; x = now() - t0
            for i, (s, g) in enumerate(sg):
                if ok[i] or P in ("none", "check", "grace"): os.preadv(fd, [B[i]], s * SZ)
            t1 = now()
            if P == "none": ok = [xxhash.xxh3_128_digest(B[i], seed=g) == d for i, (s, g, d) in enumerate(r)]
            elif P == "check": ok = [bool(v) for v in ask(cs[k], 2, sg)]
            elif P == "pin": ask(cs[k], 1, [q for q, v in zip(sg, ok) if v])
            elif P == "lock":
                for i, (s, g) in enumerate(sg):
                    if ok[i]: lk(lf, fcntl.F_UNLCK, s); ok[i] = struct.unpack_from("<Q", B[i])[0] == g
            elif P == "grace": ok = [t1 - t0 < A.grace * .9] * len(r)
            t2 = now(); l.append(t2 - t0); o.append(x + t2 - t1)
            for i, (s, g) in enumerate(sg): good = bool((np.frombuffer(B[i], np.uint64).reshape(NB, 512)[:, 0] == g).all()); c["objects"] += 1; c["accepted"] += ok[i]; c["wrong"] += ok[i] and not good; c["refused_good"] += good and not ok[i]
        with cl: C.update(c); lat.extend(l); co.extend(o)
    T = [threading.Thread(target=run, args=(k,)) for k in range(A.threads)]; t0 = now(); [t.start() for t in T]; time.sleep(A.secs - 1); stop.set(); [t.join() for t in T]; el = now() - t0; o = json.loads(ow.stdout.readline()); ow.wait(20); q = lambda v, p: round(1e3 * float(np.percentile(v, p)), 2)
    print(json.dumps({"proto": P, "kib": A.kib, "batch_ms_p50": q(lat, 50), "p99": q(lat, 99), "protect_ms_p50": q(co, 50), "protect_p99": q(co, 99), "accepted_per_s": round(C["accepted"] / el), "lost_pct": round(100 * (1 - C["accepted"] / C["objects"]), 2), "wrong": C["wrong"], "refused_good": C["refused_good"], "owner_writes_per_s": o["writes_per_s"], "owner_skipped": o.get("skipped", 0), "slots_idle_pct": round(100 * A.rate * A.grace / A.slots, 1) if P == "grace" else 0}), flush=True)
owner() if A.owner else reader()
