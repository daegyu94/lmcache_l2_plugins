# SPDX-License-Identifier: Apache-2.0
"""Store/load mix of a serving fleet, closed loop.

Per session (one adapter, one block): every instance preloads ``preload``
batches of ``keys`` objects; each waits until it finds all instances' batches
(a barrier on visibility). Then per store fraction (order rotated per block):
the counters are read; from one wall-clock start, every instance runs
``workers`` threads for ``secs``: a batch is a store of new own keys with
probability ``store_frac``, else lookup + load + unlock of a batch drawn
uniformly from the fixed preloaded set. Fleet GiB/s is the sum of successful
bytes over the common window; latencies are pooled samples.

Blocks repeat every adapter, rotating the adapter order.

usage: ratio.py --fs NAME [--kinds ...] [--fracs 0,0.2,0.4,0.6,0.8,1]
                [--blocks 3] [--secs 40] [--keys 32] [--size-kb 4096]
"""

# Standard
import argparse
import json
import os
import statistics
import subprocess
import threading
import time

# Third Party
from mixed import NODES, SPAN
from perf import adapter, ops_delta, srv_ops
from settings import LOGS, MNT
from vis import Agent, wait_dir


def pct(xs: list, q: float):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))], 2)


def cdf(xs: list) -> list:
    """Percentiles 0..100 (step 1) and 99.9 of ``xs``, in ms, for a CDF."""
    return [pct(xs, q / 100) for q in range(101)] + [pct(xs, 0.999)] if xs else []


def aggregate(out: dict, srv: dict, a) -> dict:
    c = {k: sum(r["counts"][k] for r in out.values()) for k in next(iter(out.values()))["counts"]}
    ls = [x for r in out.values() for x in r["lat_store_ms"]]
    ll = [x for r in out.values() for x in r["lat_load_ms"]]
    errors = [e for r in out.values() for e in r["errors"]]
    stuck = sum(r["stuck_workers"] for r in out.values())
    agg = {
        "store_gibps": round(sum(r["store_bytes"] for r in out.values()) / a.secs / (1 << 30), 3),
        "load_gibps": round(sum(r["load_bytes"] for r in out.values()) / a.secs / (1 << 30), 3),
        "store_p50_ms": pct(ls, 0.5), "store_p99_ms": pct(ls, 0.99), "store_n": len(ls),
        "load_p50_ms": pct(ll, 0.5), "load_p99_ms": pct(ll, 0.99), "load_n": len(ll),
        "store_cdf_ms": cdf(ls), "load_cdf_ms": cdf(ll),
        "hit": round(c["loaded"] / c["keys_asked"], 4) if c["keys_asked"] else None,
        "store_share": round(c["store_tries"] / max(1, c["store_tries"] + c["load_tries"]), 3),
        "counts": c, "errors": errors[:5], "n_errors": len(errors), "stuck": stuck,
        "srv": srv,
    }
    agg["total_gibps"] = round(agg["store_gibps"] + agg["load_gibps"], 3)
    # Hit ratios of own vs other instances' batches (counts from newer agents)
    if c.get("own_asked") is not None:
        other = c["keys_asked"] - c["own_asked"]
        agg["hit_own"] = round(c["own_loaded"] / c["own_asked"], 4) if c["own_asked"] else None
        agg["hit_other"] = round((c["loaded"] - c["own_loaded"]) / other, 4) if other else None
    # Process CPU (adapter threads included) over the cell: per GiB moved and
    # cores busy per node (the window includes the drain of the last tasks).
    cpu = sum(r.get("cpu_s", 0.0) for r in out.values())
    moved = sum(r["store_bytes"] + r["load_bytes"] for r in out.values()) / (1 << 30)
    agg["cpu_s_per_gib"] = round(cpu / moved, 3) if moved else None
    agg["cores_per_node"] = round(cpu / a.secs / len(out), 2)
    return agg


def session(kind: str, fracs: list, block: int, a, logdir: str, emit) -> None:
    """One adapter, one block: set up once, then every fraction in turn;
    ``emit(frac, agg)`` gets each result (``{"failed": ...}`` on error)."""
    # --node-size-kb: instance i's object size (a model with its own chunk
    # size); every batch is about --keys * --size-kb bytes.
    sizes = [int(x) for x in a.node_size_kb.split(",")] if a.node_size_kb else []

    def node_kb(i: int) -> int:
        return sizes[i - 1] if sizes else a.size_kb

    def node_keys(i: int) -> int:
        return max(1, a.keys * a.size_kb // node_kb(i))

    ns = "ratio_%s_b%d_%d" % (kind, block, int(time.time() * 1000))
    os.makedirs(os.path.join(MNT + "/n1", ns))
    for i in NODES:
        wait_dir(i, os.path.join(MNT + "/n%d" % i, ns))
    if a.quota_gb:  # CephFS directory quota: the stores hit EDQUOT, then it lifts
        qdir = os.path.join(MNT + "/n1", ns)
        os.setxattr(qdir, "ceph.quota.max_bytes", str(int(a.quota_gb * (1 << 30))).encode())
        threading.Timer(a.quota_lift_s, os.setxattr, (qdir, "ceph.quota.max_bytes", b"0")).start()
    # 200 GiB per instance: a session's stores (all fractions) stay below every
    # adapter's capacity (nixl_dyn also counts the peers' preloaded keys).
    base = adapter(kind, 1, ns, a.cap_gb, pool_size=200_000)
    agents: dict = {}

    def each(fn) -> dict:
        res, errs = {}, []

        def one(i: int) -> None:
            try:
                res[i] = fn(i)
            except Exception as e:  # noqa: BLE001 - reported with the run
                errs.append("n%d: %r" % (i, e))

        ts = [threading.Thread(target=one, args=(i,)) for i in NODES]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        if errs:
            raise RuntimeError("; ".join(errs))
        return res

    try:
        for i in NODES:
            cfg = json.loads(json.dumps(base).replace(MNT + "/n1/", MNT + "/n%d/" % i))
            if kind == "manifest_fs":
                cfg["adapter_params"]["pool_id"] = "n%d" % i
            if kind == "nixl_pool":  # one process per pool: a directory of its own
                own = "%s/n1/%s/nixl_pool_own_n%d" % (MNT, ns, i)
                os.makedirs(own, exist_ok=True)
                wait_dir(i, own.replace(MNT + "/n1/", MNT + "/n%d/" % i))
                cfg["backend_params"]["file_path"] = own.replace(MNT + "/n1/", MNT + "/n%d/" % i)
                cfg["pool_size"] = a.nixl_pool_size
            agents[i] = Agent(i, os.path.join(logdir, "%s_n%d.log" % (ns, i)))
            agents[i].call(
                "open", cfg=cfg, size=node_kb(i) * 1024,
                keys=2 * node_keys(i) * a.workers, align=a.align,
            )
        mix = [int(x) * 1024 for x in a.mix_kb.split(",")] if a.mix_kb else None
        assert not mix or a.workers % len(mix) == 0, "--workers: a multiple of the --mix-kb sizes"
        assert not mix or max(mix) <= a.keys * a.size_kb * 1024, "a batch must hold the largest object"
        each(lambda i: agents[i].call("prep", n=node_keys(i), workers=a.workers, mix=mix))
        pre = each(lambda i: agents[i].call("preload", own_off=i * SPAN, batches=a.preload))
        read_offs = sorted(o for r in pre.values() for o in r["ok"])
        want = len(NODES) * a.preload * (len(set(mix)) if mix else 1)
        if len(read_offs) != want:
            raise RuntimeError("preload stored %d of %d batches" % (len(read_offs), want))
        own_offs = {i: [o for o in read_offs if o // SPAN == i] for i in NODES}
        if a.read_own:  # each instance reads only what it stored (nixl_pool shares nothing)
            rdy = each(lambda i: agents[i].call("ready", offs=own_offs[i]))
        elif a.allow_miss:  # cross reads that may never hit (nixl_pool): no barrier failure
            rdy = each(lambda i: agents[i].call("ready", offs=read_offs, timeout=a.ready_timeout))
        else:
            rdy = each(lambda i: agents[i].call("ready", offs=read_offs))
        if a.read_pools:  # skew: every instance reads only these pools' batches
            pools = {int(x) for x in a.read_pools.split(",")}
            read_offs = [o for o in read_offs if o // SPAN in pools]
        if any(r["missing"] for r in rdy.values()) and not a.allow_miss:
            raise RuntimeError("preloaded batches not visible: %s" % rdy)
        if a.diag_nocheck:  # diagnostics: reads skip the payload checks
            each(lambda i: agents[i].call("nocheck"))
        # Warm the load path (not recorded), then every fraction; the first
        # fraction runs again last, to measure carry-over within the session.
        t0 = time.time() + 1.0
        each(lambda i: agents[i].call(
            "ratio", read_offs=own_offs[i] if a.read_own else read_offs,
            new_off=i * SPAN + SPAN // 4, secs=5.0,
            store_frac=0.0, start_at=t0, seed=999,
        ))
        cells = list(fracs) + ([] if a.no_repeat else [fracs[0]])
        for k, frac in enumerate(cells):
            try:
                before = srv_ops(a.srvstats)
                start_at = time.time() + 2.0
                extra = {}
                if a.rate_gibps:  # open loop: the same offered batches/s for every tier
                    extra = {"rate_hz": a.rate_gibps * (1 << 30) / len(NODES) / (a.keys * a.size_kb * 1024)}
                out = each(lambda i: agents[i].call(
                    "ratio_open" if a.rate_gibps else "ratio",
                    read_offs=own_offs[i] if a.read_own else read_offs,
                    new_off=i * SPAN + SPAN // 2 + k * (SPAN // 16), secs=a.secs,
                    store_frac=frac, start_at=start_at, seed=block * 10 + i, **extra,
                ))
                srv = ops_delta(before, srv_ops(a.srvstats))
                agg = aggregate(out, srv, a)
                agg.update(preload_batches=len(read_offs), ready_s=max(r["s"] for r in rdy.values()))
                if a.rate_gibps:
                    agg.update(offered_gibps=a.rate_gibps, arrivals=sum(r["arrivals"] for r in out.values()),
                               late=agg["counts"]["late"])
                if a.allow_miss:
                    agg["ready_missing"] = {i: r["missing"] for i, r in rdy.items()}
                if k == len(cells) - 1 and not a.no_repeat:
                    agg["repeat"] = True
            except Exception as e:  # noqa: BLE001 - a failed cell is a result
                agg = {"failed": repr(e)[:400]}
            emit(frac, agg)
    finally:
        for ag in agents.values():
            ag.close()
        subprocess.run(["rm", "-rf", os.path.join(MNT + "/n1", ns)])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--kinds", default="fs_native,nixl_dyn,manifest_fs")
    ap.add_argument("--fracs", default="0,0.2,0.4,0.6,0.8,1")
    ap.add_argument("--blocks", type=int, default=3)
    ap.add_argument("--secs", type=float, default=20.0)
    ap.add_argument("--keys", type=int, default=32)
    ap.add_argument("--size-kb", type=int, default=4096)
    ap.add_argument("--node-size-kb", default="", help="per-instance object sizes (needs --read-own)")
    ap.add_argument("--mix-kb", default="", help="object sizes every instance stores and reads, one per worker")
    ap.add_argument("--align", type=int, default=4 << 20)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--preload", type=int, default=8)
    # Capacity per instance; manifest_fs sizes its segments from it
    # (capacity / 128 in [64 MiB, 1 GiB]): 8 GiB gives 64 MiB, 128 GiB 1 GiB.
    ap.add_argument("--cap-gb", type=float, default=200.0)
    ap.add_argument("--no-repeat", action="store_true")
    ap.add_argument("--diag-nocheck", action="store_true")
    ap.add_argument("--read-pools", default="", help="e.g. 1: read only n1's batches")
    ap.add_argument("--read-own", action="store_true")
    ap.add_argument("--allow-miss", action="store_true",
                    help="read every instance's batches even if some are never visible (nixl_pool); report hit ratios")
    ap.add_argument("--ready-timeout", type=float, default=20.0, help="visibility wait with --allow-miss")
    ap.add_argument("--nixl-pool-size", type=int, default=6000)
    ap.add_argument("--quota-gb", type=float, default=0.0)
    ap.add_argument("--quota-lift-s", type=float, default=0.0)
    ap.add_argument("--rate-gibps", type=float, default=0.0,
                    help="open loop: offered GiB/s over all instances (batches arrive at a fixed rate); 0 = closed loop")
    ap.add_argument("--srvstats", default="none", choices=["none", "nfs", "ceph", "lattice", "gluster"])
    a = ap.parse_args()
    assert not a.node_size_kb or a.read_own, "mixed object sizes read their own batches only"
    logdir = os.path.join(LOGS, a.fs, "ratio")
    os.makedirs(logdir, exist_ok=True)
    kinds = a.kinds.split(",")
    res: dict = {"args": vars(a), "runs": []}
    fr = [float(x) for x in a.fracs.split(",")]
    for block in range(a.blocks):
        order = kinds[block % len(kinds):] + kinds[: block % len(kinds)]
        fracs = fr[block % len(fr):] + fr[: block % len(fr)]
        if block % 2:
            fracs.reverse()
        for kind in order:

            def emit(frac: float, r: dict, kind=kind, block=block) -> None:
                res["runs"].append({"kind": kind, "frac": frac, "block": block, **r})
                print("RATIO", kind, frac, block, json.dumps(r), flush=True)
                with open(os.path.join(logdir, "ratio.json"), "w") as f:
                    json.dump(res, f, indent=1)

            try:
                session(kind, fracs, block, a, logdir, emit)
            except Exception as e:  # noqa: BLE001 - setup failed: every cell fails
                for frac in fracs:
                    emit(frac, {"failed": "setup: " + repr(e)[:400]})
    summary = {}
    for kind in kinds:
        for frac in [float(x) for x in a.fracs.split(",")]:
            rs = [r for r in res["runs"] if r["kind"] == kind and r["frac"] == frac
                  and "failed" not in r and not r.get("repeat")]
            if rs:
                summary["%s@%g" % (kind, frac)] = {
                    k: (statistics.median(r[k] for r in rs), min(r[k] for r in rs), max(r[k] for r in rs))
                    for k in ("total_gibps", "store_gibps", "load_gibps", "hit")
                    if all(r.get(k) is not None for r in rs)
                }
    res["summary"] = summary
    with open(os.path.join(logdir, "ratio.json"), "w") as f:
        json.dump(res, f, indent=1)
    print("RATIO_SUMMARY", json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
