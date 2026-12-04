# SPDX-License-Identifier: Apache-2.0
"""Four real LMCache MP servers (one per netns) on one manifest_fs namespace.

Each server stores R requests through ServerBenchClient (CPU mode), then every
other server retrieves them and compares chunk checksums (byte-exact KV). Then
server 3 is killed with SIGKILL and restarted on the same node: it must
recover its pool, and the others must still retrieve its chunks.

usage: mp.py --fs NAME
"""

# Standard
import argparse
import json
import os
import subprocess
import sys
import time
import uuid

# Third Party
from lmcache.cli.commands.bench.server_bench.client import ServerBenchClient
from lmcache.cli.commands.bench.server_bench.config import BenchConfig
from settings import HERE, LOGS, MNT, NODE_IP, PY, on
import httpx

USER = os.environ.get("USER") or str(os.getuid())
RPC, HTTP = 6655, 8655
SPEC = "(2,16,16,8,128):float16:4"  # 512 KiB per 16-token chunk
R = 4  # requests per server, 64 tokens (4 chunks) each


def adapter(root: str, pool_id: str) -> dict:
    return {
        "type": "plugin",
        "module_path": "lmcache_l2_plugins.manifest_fs",
        "class_name": os.environ.get("LMC_ADAPTER", "ManifestFsL2Adapter"),
        "shared": True,
        "adapter_params": {
            "root": root,
            "pool_id": pool_id,
            "capacity_gb": 0.25,
            "refresh_ms": 100,
        },
    }


def start(i: int, ns: str, logdir: str) -> subprocess.Popen:
    root = MNT + "/n%d/%s" % (i, ns)
    # Created once through n1 (main); another client may still hold stale
    # attributes of the parent and refuse its own mkdir (seen on CephFS).
    # Checked on node i's own client (the driver's view of a remote node is
    # another client, which may see the directory earlier).
    wait(
        lambda: subprocess.run(on(i, ["test", "-d", root])).returncode == 0,
        "root visible on n%d" % i,
    )
    cmd = [
        os.path.join(HERE, "nx.sh"),
        str(i),
        PY,
        "-c",
        "from lmcache.cli.main import main; main()",
        "server",
        "--host",
        NODE_IP % i,
        "--port",
        str(RPC),
        "--http-host",
        NODE_IP % i,
        "--http-port",
        str(HTTP),
        "--supported-transfer-mode",
        "engine_driven",
        "--chunk-size",
        "16",
        "--hash-algorithm",
        "blake3",
        "--l1-size-gb",
        "0.0625",
        "--eviction-policy",
        "LRU",
        "--l2-adapter",
        json.dumps(adapter(root, "server-%d" % i)),
    ]
    log = open(os.path.join(logdir, "mp_server%d.log" % i), "a")
    return subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=logdir)


def http(i: int) -> str:
    return "http://%s:%d" % (NODE_IP % i, HTTP)


def wait(check, what: str, timeout: float = 90) -> float:
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if check():
                return time.time() - t0
        except (httpx.HTTPError, OSError):
            pass
        time.sleep(0.2)
    raise AssertionError("timed out: " + what)


def client(i: int) -> ServerBenchClient:
    c = ServerBenchClient(
        BenchConfig(
            rpc_url="grpc://%s:%d" % (NODE_IP % i, RPC),
            http_url=http(i),
            mode="cpu",
            transfer_mode="engine_driven",
            tp_size=1,
            use_mla=False,
            num_tokens=64,
            kvcache_shape_spec=SPEC,
            num_blocks=16,
            block_size=16,
        ),
        lambda *a: None,
    )
    c.start()
    return c


def l2_status(i: int) -> dict:
    return httpx.get(http(i) + "/status", timeout=10).json()["storage_manager"]


def drained(i: int) -> bool:
    s = l2_status(i)["store_controller"]
    return s["pending_keys_count"] == 0 and s["in_flight_task_count"] == 0


def retrieve(i: int, tokens: list, expected) -> str:
    c = client(i)
    try:
        req = c.create_request(1, uuid.uuid4().hex, "load", token_ids=tokens)
        try:
            wait(lambda: c.lookup(req).is_full_hit, "full hit on server %d" % i, 30)
        except AssertionError:
            return "no_full_hit"
        c.zero_destination(req, 0, 64)
        res = c.retrieve(req, 0, 64)
        if res is None or not res.succeeded:
            return "retrieve_failed"
        got = c.compute_checksums(req, 0, 64, operation="retrieve")
        c.release_request(req)
        return "ok" if got == expected else "wrong"
    finally:
        c.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    a = ap.parse_args()
    logdir = os.path.join(LOGS, a.fs)
    os.makedirs(logdir, exist_ok=True)
    ns = "%s_mp_%d" % (a.fs, int(time.time()))
    out: dict = {"fs": a.fs, "ns": ns}
    os.makedirs(MNT + "/n1/" + ns)
    procs = {i: start(i, ns, logdir) for i in range(1, 5)}
    try:
        for i in procs:
            wait(
                lambda i=i: httpx.get(http(i) + "/healthcheck", timeout=1).is_success,
                "ready %d" % i,
            )
        time.sleep(2)
        # A server left over from an earlier run answers on the same address.
        dead = [i for i, p in procs.items() if p.poll() is not None]
        assert not dead, "servers %s exited (port taken by an old run?)" % dead
        data = {}
        for i in procs:
            c = client(i)
            try:
                for r in range(R):
                    tokens = [uuid.uuid4().int % (2**31)] + list(range(1, 64))
                    req = c.create_request(
                        0, uuid.uuid4().hex, "store", token_ids=tokens
                    )
                    c.fill_deterministic_kv(req)
                    exp = c.compute_checksums(req, 0, 64, operation="store")
                    res = c.store(req, 0, 64)
                    assert res is not None and res.succeeded
                    c.release_request(req)
                    data[(i, r)] = (tokens, exp)
            finally:
                c.close()
            wait(lambda i=i: drained(i), "drain %d" % i)
        out["stored_chunks"] = {i: R * 4 for i in procs}
        res = {}
        for (i, r), (tokens, exp) in data.items():
            for j in procs:
                if j != i:
                    res["%d->%d:%d" % (i, j, r)] = retrieve(j, tokens, exp)
        out["cross"] = res
        out["cross_ok"] = sum(v == "ok" for v in res.values())
        out["cross_total"] = len(res)
        out["wrong"] = sum(v == "wrong" for v in res.values())
        print(
            "cross:",
            out["cross_ok"],
            "/",
            out["cross_total"],
            "wrong",
            out["wrong"],
            flush=True,
        )
        out["status_before_kill"] = {i: l2_status(i)["l2_adapters"][0] for i in procs}
        # SIGKILL server 3 (the python under sudo/nsenter/setpriv) and restart it.
        # The pattern names this run's server, so no other process can match.
        pid = int(
            subprocess.run(
                on(
                    3,
                    [
                        "pgrep",
                        "-u",
                        USER,
                        "-f",
                        r"lmcache\.cli\.main.*%s.*server-3" % ns,
                    ],
                ),
                capture_output=True,
                text=True,
            ).stdout.split()[0]
        )
        subprocess.run(on(3, ["kill", "-9", str(pid)]), check=True)
        procs[3].wait(30)
        t0 = time.time()
        procs[3] = start(3, ns, logdir)
        wait(
            lambda: httpx.get(http(3) + "/healthcheck", timeout=1).is_success,
            "restart 3",
        )
        out["restart_ready_s"] = round(time.time() - t0, 2)
        st3 = l2_status(3)["l2_adapters"][0]
        out["status_after_restart"] = st3
        res2 = {}
        for r in range(R):
            tokens, exp = data[(3, r)]
            res2["3->3:%d" % r] = retrieve(
                3, tokens, exp
            )  # own L2 after restart (L1 empty)
            res2["3->1:%d" % r] = retrieve(1, tokens, exp)  # peer after restart
        out["after_restart"] = res2
        out["after_restart_ok"] = sum(v == "ok" for v in res2.values())
        out["wrong"] += sum(v == "wrong" for v in res2.values())
        print("after restart:", res2, flush=True)
    finally:
        for p in procs.values():
            if p.poll() is None:
                for i in procs:
                    subprocess.run(
                        on(
                            i,
                            [
                                "pkill",
                                "-INT",
                                "-u",
                                USER,
                                "-f",
                                "lmcache.cli.main.*%s" % ns,
                            ],
                        )
                    )
                break
        for p in procs.values():
            try:
                p.wait(30)
            except subprocess.TimeoutExpired:
                for i in procs:
                    subprocess.run(
                        on(
                            i,
                            [
                                "pkill",
                                "-9",
                                "-u",
                                USER,
                                "-f",
                                "lmcache.cli.main.*%s" % ns,
                            ],
                        )
                    )
        with open(os.path.join(logdir, "mp.json"), "w") as f:
            json.dump(out, f, indent=1, default=str)
    expected = out.get("cross_total", 0) + len(out.get("after_restart", {}))
    got = out.get("cross_ok", 0) + out.get("after_restart_ok", 0)
    if out.get("wrong", 0) or not expected or got != expected:
        sys.exit("MP check failed: %d of %d retrievals ok" % (got, expected))


if __name__ == "__main__":
    main()
