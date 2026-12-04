# SPDX-License-Identifier: Apache-2.0
"""Serving replay through four real LMCache MP servers, one per host.

Requests share prefixes: each is one of --prefixes system prompts / documents
(Zipf popularity, --zipf), --prefix-tokens long, followed by a unique
--suffix-tokens tail, and goes to a random server (no prefix affinity, as a
load balancer without KV-aware routing). Per request: LOOKUP (contiguous
prefix hit, which makes the server fetch L2 hits), RETRIEVE the hit range,
STORE the rest. The server's L1 is small, so a prefix first computed on
another server can only come from L2.

Reported per adapter: the prefix hit ratio of requests whose prefix some
server had already stored (split by whether that server was this one, and by
the age of the first store), LOOKUP and RETRIEVE latency, requests/s.

usage: replay.py --fs NAME [--kinds ...] [--secs 60]
"""

# Standard
import argparse
import json
import os
import random
import subprocess
import threading
import time
import uuid

# Third Party
from lmcache.cli.commands.bench.server_bench.client import ServerBenchClient
from lmcache.cli.commands.bench.server_bench.config import BenchConfig
from mp import HTTP, RPC, USER, http, wait
from perf import adapter
from settings import HERE, LOGS, MNT, NODE_IP, PY, on
import httpx

BLOCK = 16  # tokens per paged-KV block
CHUNK = 16  # LMCache chunk size in tokens (--chunk-tokens)
LAYERS = 4  # --layers: KV per token is 2 * 8 heads * 128 * 2 bytes per layer (4 KiB)
NODES = (1, 2, 3, 4)


def start(kind: str, i: int, ns: str, logdir: str, a) -> subprocess.Popen:
    # One shared namespace: node 1's spec with node i's mount (as ratio.py);
    # building it with adapter(kind, i) would give each server its own tree.
    cfg = json.loads(json.dumps(adapter(kind, 1, ns, a.cap_gb)).replace(MNT + "/n1/", MNT + "/n%d/" % i))
    cfg["shared"] = True  # every adapter here mounts one fleet-shared tree
    if kind == "manifest_fs":
        cfg["adapter_params"]["pool_id"] = "n%d" % i
    elif a.lru:  # per-key adapters: LMCache's L2 eviction controller, LRU
        if kind.startswith("fs_native"):
            cfg["max_capacity_gb"] = a.cap_gb
        cfg["eviction"] = {"eviction_policy": "LRU"}
    l1_gb = a.l1_gb
    cmd = [
        os.path.join(HERE, "nx.sh"), str(i), PY, "-c",
        "from lmcache.cli.main import main; main()", "server",
        "--host", NODE_IP % i, "--port", str(RPC),
        "--http-host", NODE_IP % i, "--http-port", str(HTTP),
        "--supported-transfer-mode", "engine_driven",
        "--chunk-size", str(CHUNK), "--hash-algorithm", "blake3",
        "--l1-size-gb", str(l1_gb), "--eviction-policy", "LRU",
        "--max-workers", str(a.max_workers),
        "--l2-adapter", json.dumps(cfg),
    ]
    log = open(os.path.join(logdir, "replay_%s_server%d.log" % (kind, i)), "a")
    return subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=logdir)


def client(i: int, tokens: int, index: int) -> ServerBenchClient:
    c = ServerBenchClient(
        BenchConfig(
            rpc_url="grpc://%s:%d" % (NODE_IP % i, RPC), http_url=http(i),
            mode="cpu", transfer_mode="engine_driven", tp_size=1, use_mla=False,
            num_tokens=tokens,
            # (kv, blocks, block size, KV heads, head size):dtype:layers
            kvcache_shape_spec="(2,%d,%d,8,128):float16:%d" % (max(32, -(-tokens // BLOCK)), BLOCK, LAYERS),
            num_blocks=max(32, -(-tokens // BLOCK)), block_size=BLOCK,
        ),
        lambda *a: None,
        # Its own instance IDs on the server: clients sharing one re-register
        # each other's KV cache, and a request between failed with "No KV cache
        # registered".
        client_index=index,
    )
    c.start()
    return c


def pct(xs: list, q: float):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))], 2) if xs else None


def one(kind: str, a, logdir: str) -> dict:
    ns = "replay_%s_%d" % (kind, int(time.time() * 1000))
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in NODES:
        wait(lambda i=i: subprocess.run(on(i, ["test", "-d", MNT + "/n%d/%s" % (i, ns)])).returncode == 0,
             "ns on n%d" % i)
    procs = {i: start(kind, i, ns, logdir, a) for i in NODES}
    total = a.prefix_tokens + a.suffix_tokens
    pchunks = a.prefix_tokens // CHUNK
    rng0 = random.Random(7)
    prefixes = [[rng0.randrange(1, 2**31) for _ in range(a.prefix_tokens)] for _ in range(a.prefixes)]
    weights = [1.0 / (r + 1) ** a.zipf for r in range(a.prefixes)]
    first: dict = {}  # prefix -> (time stored, server)
    lock = threading.Lock()
    recs: list = []
    errors: list = []
    try:
        for i in procs:
            wait(lambda i=i: httpx.get(http(i) + "/healthcheck", timeout=1).is_success, "ready %d" % i)
        time.sleep(2)
        dead = [i for i, p in procs.items() if p.poll() is not None]
        assert not dead, "servers %s exited" % dead
        end = time.time() + a.secs

        def worker(w: int) -> None:
            rng = random.Random(1000 + w)
            clients = {}
            try:
                clients = {i: client(i, total, w) for i in NODES}
                while time.time() < end:
                    p = rng.choices(range(a.prefixes), weights)[0]
                    i = rng.choice(NODES)
                    c = clients[i]
                    tokens = prefixes[p] + [rng.randrange(1, 2**31) for _ in range(a.suffix_tokens)]
                    with lock:
                        prev = first.get(p)
                    t0 = time.time()
                    req = c.create_request(0, uuid.uuid4().hex, "replay", token_ids=tokens)
                    lk = c.lookup(req)
                    hit = lk.hit_chunks if lk.succeeded else 0
                    t1 = time.time()
                    ok = True
                    if hit:
                        r = c.retrieve(req, 0, hit * CHUNK)
                        ok = r is not None and r.succeeded
                    t2 = time.time()
                    if hit < req.total_chunks:
                        s = c.store(req, hit * CHUNK, (req.total_chunks - hit) * CHUNK)
                        ok = ok and s is not None and s.succeeded
                    t3 = time.time()
                    c.release_request(req)
                    with lock:
                        if p not in first:
                            first[p] = (t3, i)
                        recs.append({
                            "seen": prev is not None,
                            "same": prev is not None and prev[1] == i,
                            "age": t0 - prev[0] if prev else None,
                            "hit": min(hit, pchunks), "lookup_ms": lk.latency_ms,
                            "retrieve_ms": (t2 - t1) * 1000 if hit else None,
                            "req_ms": (t3 - t0) * 1000, "ok": ok,
                        })
            except Exception as e:  # noqa: BLE001 - reported with the run
                with lock:
                    errors.append(repr(e)[:300])
            finally:
                for c in clients.values():
                    try:
                        c.close()
                    except Exception:  # noqa: BLE001
                        pass

        ts = [threading.Thread(target=worker, args=(w,)) for w in range(a.threads)]
        for t in ts:
            t.start()
        for t in ts:
            t.join(a.secs + 300)
    finally:
        for i in procs:
            subprocess.run(on(i, ["pkill", "-INT", "-u", USER, "-f", "lmcache.cli.main.*%s" % ns]))
        for p in procs.values():
            try:
                p.wait(30)
            except subprocess.TimeoutExpired:
                for i in procs:
                    subprocess.run(on(i, ["pkill", "-9", "-u", USER, "-f", "lmcache.cli.main.*%s" % ns]))
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])

    def ratio(rs: list):
        return round(sum(r["hit"] for r in rs) / (len(rs) * pchunks), 4) if rs else None

    seen = [r for r in recs if r["seen"]]
    other = [r for r in seen if not r["same"]]
    out = {
        "requests": len(recs), "req_per_s": round(len(recs) / a.secs, 1),
        "errors": errors[:3], "n_errors": len(errors), "failed_transfers": sum(not r["ok"] for r in recs),
        "seen_prefix_requests": len(seen),
        "prefix_hit_seen": ratio(seen), "prefix_hit_other_server": ratio(other),
        "prefix_hit_same_server": ratio([r for r in seen if r["same"]]),
        "lookup_p50_ms": pct([r["lookup_ms"] for r in recs], 0.5),
        "lookup_p99_ms": pct([r["lookup_ms"] for r in recs], 0.99),
        "retrieve_p50_ms": pct([r["retrieve_ms"] for r in recs if r["retrieve_ms"]], 0.5),
        "retrieve_p99_ms": pct([r["retrieve_ms"] for r in recs if r["retrieve_ms"]], 0.99),
        "req_p50_ms": pct([r["req_ms"] for r in recs], 0.5),
        "req_p99_ms": pct([r["req_ms"] for r in recs], 0.99),
    }
    for lo, hi in ((0, 1), (1, 5), (5, 30), (30, 1e9)):
        rs = [r for r in other if lo <= r["age"] < hi]
        out["hit_other_age_%g_%g" % (lo, hi if hi < 1e9 else -1)] = (ratio(rs), len(rs))
    return out


def main() -> None:
    global CHUNK, LAYERS
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--kinds", default="fs_native,nixl_dyn,manifest_fs")
    ap.add_argument("--secs", type=float, default=60.0)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--prefixes", type=int, default=200)
    ap.add_argument("--zipf", type=float, default=1.0)
    ap.add_argument("--prefix-tokens", type=int, default=256)
    ap.add_argument("--suffix-tokens", type=int, default=64)
    ap.add_argument("--l1-gb", type=float, default=0.25)
    ap.add_argument("--cap-gb", type=float, default=64.0, help="L2 capacity per server")
    ap.add_argument("--lru", action="store_true", help="fs_native/nixl: LMCache LRU eviction at --cap-gb")
    ap.add_argument("--chunk-tokens", type=int, default=CHUNK, help="LMCache chunk size (multiple of 16)")
    ap.add_argument("--layers", type=int, default=LAYERS, help="KV layers (32: Llama-3.1-8B, 128 KiB/token)")
    ap.add_argument("--max-workers", type=int, default=1, help="server STORE/RETRIEVE and LOOKUP threads (LMCache default 1)")
    a = ap.parse_args()
    CHUNK, LAYERS = a.chunk_tokens, a.layers
    assert CHUNK % BLOCK == 0 and a.prefix_tokens % CHUNK == 0, "chunk must divide the prefix"
    logdir = os.path.join(LOGS, a.fs, "replay")
    os.makedirs(logdir, exist_ok=True)
    res = {}
    for kind in a.kinds.split(","):
        try:
            res[kind] = one(kind, a, logdir)
        except Exception as e:  # noqa: BLE001 - a failed adapter is a result
            res[kind] = {"failed": repr(e)[:400]}
        print("REPLAY", kind, json.dumps(res[kind]), flush=True)
        with open(os.path.join(logdir, "replay.json"), "w") as f:
            json.dump({"args": vars(a), "res": res}, f, indent=1)


if __name__ == "__main__":
    main()
