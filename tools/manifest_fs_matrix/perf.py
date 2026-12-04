# SPDX-License-Identifier: Apache-2.0
"""Store/load throughput and client CPU of L2 adapters on the matrix mounts.

Runs `lmcache bench l2` in node i's netns (nx.sh) for 1 and for 4 clients at
once, for fs_native (O_DIRECT) and manifest_fs, and records per-client MB/s
and client CPU seconds per GiB (getrusage of the bench process). Each client
writes its own keys; with 4 clients the store and load phases overlap only
roughly (clients start together), so the aggregate is a sum of per-client
rates, not a timed aggregate.

usage: perf.py --fs NAME [--reps 3] [--rounds 32] [--size-kb 16384] [--in-flight 4]
"""

# Standard
import argparse
import json
import os
import re
import statistics
import subprocess
import time

# Third Party
from settings import HERE, LOGS, MNT, PY, get, on

MFS_WORKERS = int(os.environ.get("MFS_WORKERS", 4))  # num_workers (default 4); --mfs-workers
MFS_IO = int(os.environ.get("MFS_IO", 64))  # manifest_fs io_threads (its default 64); --mfs-io, MFS_IO
MFS_SYNC = os.environ.get("MFS_SYNC", "1") == "1"  # manifest_fs sync_log (its default); --mfs-nosync, MFS_SYNC=0

WRAP = (
    "import resource, sys\n"
    "from lmcache.cli.main import main\n"
    "try:\n"
    "    main()\n"
    "finally:\n"
    "    r = resource.getrusage(resource.RUSAGE_SELF)\n"
    "    print('CPU_S %.3f' % (r.ru_utime + r.ru_stime), flush=True)\n"
)

# Peers are indexed asynchronously after the adapter opens (lookups miss until
# then). For cross-pool runs, hold the adapter's constructor until the peer
# index holds `n` entries, and print how long that took (join-to-visible).
WAIT_PEERS = (
    "import time\n"
    "from lmcache_l2_plugins.manifest_fs.adapter import ManifestFsL2Adapter as _A\n"
    "_init = _A.__init__\n"
    "def _w(self, *a, **k):\n"
    "    _init(self, *a, **k)\n"
    "    t = time.monotonic()\n"
    "    while time.monotonic() - t < 60:\n"
    "        s = self.report_status()\n"
    "        if s['peer_entries'] >= %d:\n"
    "            break\n"
    "        time.sleep(0.005)\n"
    "    print('PEER_INDEX_S %%.3f %%d' %% (time.monotonic() - t, s['peer_entries']), flush=True)\n"
    "_A.__init__ = _w\n"
)


def adapter(
    kind: str, node: int, ns: str, cap_gb: float, pool_size: int = 1024
) -> dict:
    d = os.path.join(MNT + "/n%d" % node, ns)
    if kind in ("fs_native", "fs_native_buf"):
        return {
            "type": "fs_native",
            "base_path": os.path.join(d, "fsn_n%d" % node),
            # O_DIRECT needs buffers aligned to st_blksize (1 MiB on NFS, 4 MiB
            # on CephFS); smaller objects run buffered, fs_native's default.
            "use_odirect": kind == "fs_native",
        }
    if kind in ("nixl_dyn", "nixl_pool"):
        path = os.path.join(d, "%s_n%d" % (kind, node))
        # Created through n1 (the driver's view of a remote node is read-only),
        # then waited for on node's own client: NIXL expects the directory.
        os.makedirs(
            os.path.join(MNT + "/n1", ns, "%s_n%d" % (kind, node)), exist_ok=True
        )
        for _ in range(300):
            if subprocess.run(on(node, ["test", "-d", path])).returncode == 0:
                break
            time.sleep(0.1)
        ad = {
            "type": "nixl_store_dynamic" if kind == "nixl_dyn" else "nixl_store",
            "backend": "POSIX",
            "backend_params": {
                "file_path": path,
                "use_direct_io": "true",
                "max_capacity_gb": str(max(1, int(cap_gb + 0.999))),
            },
        }
        if kind == "nixl_pool":
            ad["pool_size"] = pool_size
        return ad
    cfg_mfs = {
        "type": "plugin",
        "module_path": "lmcache_l2_plugins.manifest_fs",
        # MFS_CLASS: rustval.sh's A/B (ManifestFsNativeL2Adapter: the Rust connector)
        "class_name": os.environ.get("MFS_CLASS", "ManifestFsL2Adapter"),
        "shared": True,
        "adapter_params": {
            "root": os.path.join(d, "mfs"),
            "pool_id": "n%d" % node,
            "capacity_gb": cap_gb,
            # MFS_REFRESH_MS / MFS_MISS_REFRESH_MS: refresh_exp.py's sweep
            "refresh_ms": int(os.environ.get("MFS_REFRESH_MS", 200)),
            "miss_refresh_ms": int(os.environ.get("MFS_MISS_REFRESH_MS", 20)),
            "num_workers": MFS_WORKERS,
            # MFS_OPEN_SEGMENTS: segsplit.sh's A/B (default: the plugin's)
            **({"open_segments": int(os.environ["MFS_OPEN_SEGMENTS"])} if "MFS_OPEN_SEGMENTS" in os.environ else {}),
            "io_threads": MFS_IO,
            "sync_log": MFS_SYNC,
        },
    }
    if "MFS_LOAD_PRIORITY" in os.environ:  # loadprio.sh's A/B (newer plugin only)
        cfg_mfs["adapter_params"]["load_priority"] = os.environ["MFS_LOAD_PRIORITY"] == "1"
    return cfg_mfs


def parse(txt: str) -> dict:
    out: dict = {}
    sec = None
    for ln in txt.splitlines():
        m = re.match(r"^-+ (\w+) -+$", ln.strip())
        if m:
            sec = m.group(1).lower()
            continue
        m = re.match(
            r"^(Throughput avg \(MB/s\)|Total success|Total keys|Duration avg \(ms\)|Duration p50 \(ms\)):\s+([\d.]+)",
            ln,
        )
        if m and sec:
            key = {
                "Throughput avg (MB/s)": "mbps",
                "Total success": "ok",
                "Total keys": "keys",
                "Duration avg (ms)": "ms_avg",
                "Duration p50 (ms)": "ms_p50",
            }[m.group(1)]
            out.setdefault(sec, {})[key] = float(m.group(2))
        m = re.match(r"^PEER_INDEX_S ([\d.]+) (\d+)", ln)
        if m:
            out["peer_index_s"], out["peer_entries"] = (
                float(m.group(1)),
                int(m.group(2)),
            )
        m = re.match(r"^CPU_S ([\d.]+)", ln)
        if m:
            out["cpu_s"] = float(m.group(1))
    return out


# NFSv4 operation numbers (RFC 8881) counted by nfsd in proc4ops; "meta" sums
# the namespace and attribute ops a per-key adapter drives (not SEQUENCE/PUTFH,
# which every compound carries).
NFS4_OPS = {"ACCESS": 3, "CLOSE": 4, "COMMIT": 5, "CREATE": 6, "GETATTR": 9,
            "LOOKUP": 15, "OPEN": 18, "READ": 25, "READDIR": 26, "REMOVE": 28,
            "RENAME": 29, "SETATTR": 34, "WRITE": 38}
NFS4_META = ("ACCESS", "CLOSE", "CREATE", "GETATTR", "LOOKUP", "OPEN", "READDIR",
             "REMOVE", "RENAME", "SETATTR")


def srv_ops(how: str) -> dict:
    """Server request counters: NFS (nfsd on LMC_NFS_HOST) or CephFS (active MDS)."""
    if how == "nfs":
        txt = subprocess.run(
            ["ssh", "-T", get("LMC_NFS_HOST", "nfs-server"), "cat /proc/net/rpc/nfsd"],
            capture_output=True, text=True,
        ).stdout
        ops = {}
        for ln in txt.splitlines():
            f = ln.split()
            if f and f[0] == "proc4ops":
                counts = [int(x) for x in f[2:]]
                for name, i in NFS4_OPS.items():
                    ops[name] = counts[i] if i < len(counts) else 0
        if ops:
            ops["meta"] = sum(ops[k] for k in NFS4_META)
            ops["data"] = sum(ops[k] for k in ("READ", "WRITE", "COMMIT"))
        return ops
    if how == "gluster":  # brick FOPs over all bricks (volume profile)
        txt = subprocess.run(
            [
                "ssh",
                "-T",
                get("LMC_GLUSTER_HOST", "gluster-server"),
                "sudo gluster volume profile lmc info cumulative",
            ],
            capture_output=True,
            text=True,
        ).stdout
        ops = {"brick_meta": 0, "brick_data": 0}
        for ln in txt.splitlines():
            f = ln.split()
            if len(f) >= 6 and f[-1].isupper() and f[-2].isdigit():
                k = (
                    "brick_data"
                    if f[-1] in ("READ", "WRITE", "FSYNC", "FXATTROP")
                    else "brick_meta"
                )
                ops[k] += int(f[-2])
        return ops
    if how == "lattice":  # a Lattice pNFS MDS: its per-op counters
        txt = subprocess.run(
            [
                "ssh",
                "-T",
                get("LMC_PNFS_MDS_HOST", "pnfs-mds"),
                "curl -s localhost:9090/metrics",
            ],
            capture_output=True,
            text=True,
        ).stdout
        ops = {"mds_meta": 0, "mds_data": 0}
        for ln in txt.splitlines():
            if ln.startswith('pnfs_mds_nfs_op{op="'):
                op = ln.split('"')[1]
                n = int(float(ln.split()[-1]))
                ops[
                    "mds_data" if op in ("read", "write", "commit") else "mds_meta"
                ] += n
        return ops
    if how == "ceph":
        txt = subprocess.run(
            ["sudo", "bash", os.path.join(HERE, "ceph.sh"), "mdsops"],
            capture_output=True,
            text=True,
        ).stdout
        try:
            return {"mds": sum(json.loads(txt).values())}
        except ValueError:
            return {}
    return {}


def ops_delta(a: dict, b: dict) -> dict:
    return {k: b[k] - a[k] for k in b if k in a}


def run(kind: str, nodes: list, a, tag: str, logdir: str) -> dict:
    ns = "perf_%s_%s" % (tag, int(time.time() * 1000))
    os.makedirs(os.path.join(MNT + "/n1", ns))
    # CephFS: files created below inherit the directory layout.
    for attr, val in (
        ("stripe_unit", a.ceph_stripe_unit),
        ("stripe_count", a.ceph_stripe_count),
        ("object_size", a.ceph_object_size),
    ):
        if val:
            os.setxattr(
                os.path.join(MNT + "/n1", ns),
                "ceph.dir.layout." + attr,
                str(val).encode(),
            )
    # Created through n1; another client may not see it yet (cached negative
    # lookup), and the adapter would fail to create its root below it.
    for i in nodes:
        path = os.path.join(MNT + "/n%d" % i, ns)
        for _ in range(300):
            if subprocess.run(on(i, ["test", "-d", path])).returncode == 0:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("%s not visible on n%d" % (path, i))
    procs = {}
    before = srv_ops(a.srvstats)
    gib = (
        a.rounds * a.in_flight * a.num_keys * a.size_kb / 1024 / 1024
    )  # per op, per client
    for i in nodes:
        cmd = [
            os.path.join(HERE, "nx.sh"),
            str(i),
            PY,
            "-c",
            WRAP,
            "bench",
            "l2",
            "--l2-adapter",
            json.dumps(
                adapter(
                    kind,
                    i,
                    ns,
                    max(1.0, 3 * gib),
                    pool_size=(a.rounds + 2) * a.in_flight * a.num_keys + 64,
                )
            ),
            "--num-keys",
            str(a.num_keys),
            "--data-size-kb",
            str(a.size_kb),
            "--in-flight",
            str(a.in_flight),
            "--rounds",
            str(a.rounds),
            "--warmup-rounds",
            "2",
            "--l1-align-bytes",
            str(a.align),
        ]
        log = open(os.path.join(logdir, "%s_n%d.log" % (tag, i)), "w")
        procs[i] = (
            subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, text=True),
            log,
        )
    res = {}
    for i, (p, log) in procs.items():
        p.wait(1800)
        log.close()
        r = parse(open(log.name).read())
        r["rc"] = p.returncode
        # CPU per GiB moved: store + load bytes (warmup included in both).
        moved = (a.rounds + 2) * a.in_flight * a.num_keys * a.size_kb / 1024 / 1024 * 2
        if "cpu_s" in r:
            r["cpu_s_per_gib"] = round(r["cpu_s"] / moved, 4)
        res[i] = r
    res["srv"] = ops_delta(before, srv_ops(a.srvstats))
    subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])
    return res


def bench(
    kind: str,
    node: int,
    ns: str,
    pool: int,
    args: list,
    tag: str,
    logdir: str,
    peers: int = 0,
) -> dict:
    """One bench process on node; its adapter is pool `pool`'s (fs_native: that
    node's directory; manifest_fs: its own pool `n<node>`, peers in the root)."""
    ad = adapter(kind, pool, ns, 16.0)
    if kind in ("fs_native", "fs_native_buf"):
        ad["base_path"] = os.path.join(MNT + "/n%d" % node, ns, "fsn_n%d" % pool)
    elif kind == "nixl_dyn":
        ad["backend_params"]["file_path"] = os.path.join(
            MNT + "/n%d" % node, ns, "nixl_dyn_n%d" % pool
        )
    else:
        ad["adapter_params"]["root"] = os.path.join(MNT + "/n%d" % node, ns, "mfs")
        ad["adapter_params"]["pool_id"] = "n%d" % node
    log = os.path.join(logdir, "%s.log" % tag)
    with open(log, "w") as f:
        rc = subprocess.run(
            [
                os.path.join(HERE, "nx.sh"),
                str(node),
                PY,
                "-c",
                (WAIT_PEERS % peers if kind == "manifest_fs" and peers else "") + WRAP,
                "bench",
                "l2",
                "--l2-adapter",
                json.dumps(ad),
            ]
            + args,
            stdout=f,
            stderr=subprocess.STDOUT,
            timeout=1800,
        ).returncode
    r = parse(open(log).read())
    r["rc"] = rc
    return r


def cross(a, logdir: str) -> dict:
    """Keys stored by n1, then looked up and loaded by new processes on n1
    (own, restarted), n2 (same host) and n3 (other host)."""
    small_kb = max(1024, a.align // 1024)  # a multiple of the L1 alignment
    small = [
        "--num-keys",
        "32",
        "--in-flight",
        "1",
        "--data-size-kb",
        str(small_kb),
        "--rounds",
        "30",
        "--warmup-rounds",
        "2",
        "--l1-align-bytes",
        str(a.align),
    ]
    big = [
        "--num-keys",
        "1",
        "--in-flight",
        str(a.in_flight),
        "--data-size-kb",
        str(a.size_kb),
        "--rounds",
        str(a.rounds),
        "--warmup-rounds",
        "2",
        "--l1-align-bytes",
        str(a.align),
    ]
    out: dict = {}
    for kind in a.kinds.split(","):
        for rep in range(a.reps):
            ns = "xperf_%s_%d" % (kind, int(time.time() * 1000))
            os.makedirs(os.path.join(MNT + "/n1", ns))
            for i in (2, 3):
                path = os.path.join(MNT + "/n%d" % i, ns)
                for _ in range(300):
                    if subprocess.run(on(i, ["test", "-d", path])).returncode == 0:
                        break
                    time.sleep(0.1)
            t = "%s_x_r%d" % (kind, rep)
            r = {
                "store_small": bench(
                    kind,
                    1,
                    ns,
                    1,
                    small + ["--only", "store"],
                    t + "_store_small",
                    logdir,
                ),
                "store_big": None,
            }
            # manifest_fs: the big run must not reuse the small keys' pool.
            time.sleep(2)
            for who in (1, 2, 3):
                r["lookup_n%d" % who] = bench(
                    kind,
                    who,
                    ns,
                    1,
                    small + ["--only", "lookup", "--lookup-max-hit-rate", "1.0"],
                    t + "_lookup_n%d" % who,
                    logdir,
                    peers=0 if who == 1 else 32 * 32,
                )
            # Misses on another host: keys past the stored range (serving's common case).
            r["lookup_miss_n3"] = bench(
                kind,
                3,
                ns,
                1,
                small + ["--only", "lookup", "--lookup-max-hit-rate", "0.0"],
                t + "_lookup_miss_n3",
                logdir,
                peers=32 * 32,
            )
            subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])
            ns = ns + "_big"
            os.makedirs(os.path.join(MNT + "/n1", ns))
            for i in (3,):
                path = os.path.join(MNT + "/n%d" % i, ns)
                for _ in range(300):
                    if subprocess.run(on(i, ["test", "-d", path])).returncode == 0:
                        break
                    time.sleep(0.1)
            r["store_big"] = bench(
                kind, 1, ns, 1, big + ["--only", "store"], t + "_store_big", logdir
            )
            time.sleep(2)
            r["load_big_n3"] = bench(
                kind,
                3,
                ns,
                1,
                big + ["--only", "load"],
                t + "_load_big_n3",
                logdir,
                peers=(a.rounds + 2) * a.in_flight,
            )
            subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])
            out.setdefault(kind, []).append(r)
            print("CROSS", t, json.dumps(r), flush=True)
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--rounds", type=int, default=32)
    ap.add_argument("--size-kb", type=int, default=16384)
    ap.add_argument("--in-flight", type=int, default=4)
    ap.add_argument("--num-keys", type=int, default=1)
    ap.add_argument("--mfs-workers", type=int, default=4)
    ap.add_argument("--mfs-io", type=int, default=64)
    ap.add_argument("--mfs-nosync", action="store_true")
    ap.add_argument("--ceph-object-size", type=int, default=0)  # 0: the filesystem's
    ap.add_argument("--ceph-stripe-unit", type=int, default=0)
    ap.add_argument("--ceph-stripe-count", type=int, default=0)
    ap.add_argument("--kinds", default="fs_native,manifest_fs")
    # fs_native checks O_DIRECT buffers against st_blksize (1 MiB on NFS,
    # 4 MiB, the object size, on CephFS).
    ap.add_argument("--align", type=int, default=1 << 20)
    ap.add_argument("--clients", default="1,4")
    ap.add_argument("--mode", default="tput", choices=["tput", "cross"])
    ap.add_argument(
        "--srvstats",
        default="none",
        choices=["none", "nfs", "ceph", "lattice", "gluster"],
    )
    a = ap.parse_args()
    global MFS_WORKERS, MFS_IO, MFS_SYNC
    MFS_WORKERS = a.mfs_workers
    MFS_IO = a.mfs_io
    MFS_SYNC = not a.mfs_nosync
    logdir = os.path.join(LOGS, a.fs, "perf")
    os.makedirs(logdir, exist_ok=True)
    if a.mode == "cross":
        res = cross(a, logdir)
        with open(os.path.join(logdir, "cross.json"), "w") as f:
            json.dump(res, f, indent=1)
        return
    out = {"args": vars(a), "runs": {}}
    for nc in [int(x) for x in a.clients.split(",")]:
        for kind in a.kinds.split(","):
            reps = []
            for rep in range(a.reps):
                tag = "%s_c%d_r%d" % (kind, nc, rep)
                reps.append(run(kind, list(range(1, nc + 1)), a, tag, logdir))
                print(tag, json.dumps(reps[-1]), flush=True)
            summ = {}
            for op in ("store", "load"):
                per = [
                    r[i][op]["mbps"]
                    for r in reps
                    for i in r
                    if i != "srv" and op in r[i]
                ]
                agg = [
                    sum(r[i][op]["mbps"] for i in r if i != "srv" and op in r[i])
                    for r in reps
                ]
                summ[op] = {
                    "per_client_gibps_med": round(statistics.median(per) / 1024, 3)
                    if per
                    else None,
                    "aggregate_gibps_med": round(statistics.median(agg) / 1024, 3)
                    if agg
                    else None,
                }
            cpu = [
                r[i]["cpu_s_per_gib"]
                for r in reps
                for i in r
                if i != "srv" and "cpu_s_per_gib" in r[i]
            ]
            srv = [r["srv"] for r in reps if r.get("srv")]
            if srv:
                summ["srv_ops_med"] = {
                    k: statistics.median(x[k] for x in srv) for k in srv[0]
                }
            summ["cpu_s_per_gib_med"] = (
                round(statistics.median(cpu), 4) if cpu else None
            )
            summ["failed"] = sum(
                1
                for r in reps
                for i in r
                if i != "srv"
                and r[i].get("rc")
                or any(
                    r[i].get(op, {}).get("ok") != r[i].get(op, {}).get("keys")
                    for op in ("store", "load")
                )
            )
            out["runs"]["%s_c%d" % (kind, nc)] = {"summary": summ, "reps": reps}
            print("SUMMARY", kind, nc, json.dumps(summ), flush=True)
    with open(os.path.join(logdir, "perf.json"), "w") as f:
        json.dump(out, f, indent=1)


if __name__ == "__main__":
    main()
