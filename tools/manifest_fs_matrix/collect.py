# SPDX-License-Identifier: Apache-2.0
"""Collect the final 1x4 results into markdown tables (medians over blocks).

usage: collect.py [--logs DIR] > results.md
"""

# Standard
import argparse
import glob
import json
import os
import statistics

KINDS = ("fs_native", "nixl_dyn", "manifest_fs")
# Full adapter names for every user-facing label (harness kinds are short).
LABEL = {"fs_native": "fs_native", "nixl_dyn": "nixl_store_dynamic", "nixl_pool": "nixl_store (pool)",
         "manifest_fs": "manifest_fs", "fs_native_buf": "fs_native (buffered)"}
FS = (("pnfs", "pNFS (Lattice)"), ("cephfs", "CephFS"), ("gluster", "GlusterFS"))
SHORT = {"pnfs": "pnfs", "cephfs": "ceph", "gluster": "gluster"}


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def f(x, nd=2):
    return "-" if x is None else ("%.*f" % (nd, x))


def load(path):
    try:
        with open(path) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def ratio_table(L, out):
    out.append("## Store/load ratio sweep (fleet GiB/s, median of 3 blocks; hit)\n")
    for fs, name in FS:
        d = load(os.path.join(L, fs, "ratio", "ratio.json"))
        if not d:
            continue
        runs = [r for r in d["runs"] if "failed" not in r and not r.get("repeat")]
        fr = sorted({r["frac"] for r in runs})
        out.append("**%s**\n" % name)
        out.append("| store % | " + " | ".join(LABEL[k] for k in KINDS) + " | load p50/p99 ms (" + ", ".join(LABEL[k] for k in KINDS) + ") |")
        out.append("|---|" + "---|" * (len(KINDS) + 1))
        for x in fr:
            cells, lat = [], []
            for k in KINDS:
                rs = [r for r in runs if r["kind"] == k and r["frac"] == x]
                cells.append("%s (%s)" % (f(med(r["total_gibps"] for r in rs)), f(med(r["hit"] for r in rs), 3)))
                lat.append("%s/%s" % (f(med(r["load_p50_ms"] for r in rs), 0), f(med(r["load_p99_ms"] for r in rs), 0)))
            out.append("| %d | %s | %s |" % (round(x * 100), " | ".join(cells), ", ".join(lat)))
        fails = [r for r in d["runs"] if "failed" in r]
        reps = [r for r in d["runs"] if r.get("repeat")]
        if reps:
            out.append("\ncarry-over check (first fraction repeated at the end of each session): " + "; ".join(
                "%s %.0f%%: %s" % (r["kind"], r["frac"] * 100, f(r.get("total_gibps"))) for r in reps))
        out.append("\nfailed cells: %d\n" % len(fails))


def mixed_table(L, out):
    out.append("## Mixed fleet (writers + lookups; median of 3 adapter orders)\n")
    out.append("| FS | adapter | store GiB/s | lookup p50/p99 ms | stored-key hit | server meta ops/GiB |")
    out.append("|---|---|---|---|---|---|")
    for fs, name in FS:
        ds = [load(p) for p in glob.glob(os.path.join(L, fs, "mixed", "mixed_*.json"))]
        ds = [d for d in ds if d]
        for k in KINDS:
            ag = [d[k]["agg"] for d in ds if k in d and "agg" in d[k]]
            if not ag:
                continue
            meta = med(a.get("mds_per_gib", a.get("brick_meta_per_gib", a.get("mds_meta_per_gib"))) for a in ag)
            out.append("| %s | %s | %s | %s/%s | %s | %s |" % (
                name, LABEL[k], f(med(a["store_gibps_sum"] for a in ag)),
                f(med(a["lookup_p50_ms_max"] for a in ag)), f(med(a["lookup_p99_ms_max"] for a in ag)),
                f(med(a["stored_hit_ratio_mean"] for a in ag), 3), f(meta, 1)))
    out.append("")


def mdload_table(L, out):
    out.append("## Metadata-server stress from another tenant (none / medium / heavy)\n")
    out.append("| FS | adapter | store GiB/s | lookup p99 ms | time-to-visible s |")
    out.append("|---|---|---|---|---|")
    for fs, name in FS:
        for k in KINDS:
            st, p99, vis = [], [], []
            for lv in ("none", "medium", "heavy"):
                d = load(os.path.join(L, "%s-md%s" % (fs, lv), "mixed", "mixed_fs_native-nixl_dyn-manifest_fs.json"))
                d = d or next((load(p) for p in glob.glob(os.path.join(L, "%s-md%s" % (fs, lv), "mixed", "*.json"))), None)
                v = load(os.path.join(L, "%s-md%s" % (fs, lv), "vis", "vis.json"))
                a = d[k]["agg"] if d and k in d else {}
                st.append(f(a.get("store_gibps_sum")))
                p99.append(f(a.get("lookup_p99_ms_max")))
                vis.append(f(v[k]["visible_s_med"], 3) if v and k in v else "-")
            out.append("| %s | %s | %s | %s | %s |" % (name, LABEL[k], " / ".join(st), " / ".join(p99), " / ".join(vis)))
    out.append("")


def conc_table(L, out):
    out.append("## Concurrency (batches in flight per instance, 50 % store; GiB/s, load p50/p99 ms, CPU s/GiB)\n")
    out.append("| FS | W | " + " | ".join(LABEL[k] for k in KINDS) + " |")
    out.append("|---|---|" + "---|" * len(KINDS))
    for fs, name in FS:
        for w in (1, 4, 8, 16):
            d = load(os.path.join(L, "%s-conc-w%d" % (SHORT[fs], w), "ratio", "ratio.json"))
            if not d:
                continue
            cells = []
            for k in KINDS:
                rs = [r for r in d["runs"] if r["kind"] == k and "failed" not in r]
                cells.append("%s, %s/%s, %s" % (
                    f(med(r["total_gibps"] for r in rs)), f(med(r["load_p50_ms"] for r in rs), 0),
                    f(med(r["load_p99_ms"] for r in rs), 0), f(med(r.get("cpu_s_per_gib") for r in rs), 3)))
            out.append("| %s | %d | %s |" % (name, w, " | ".join(cells)))
    out.append("")


def loadprio_table(L, out):
    out.append("## load_priority A/B (manifest_fs; off -> on; medians of 2 blocks)\n")
    out.append("| FS | W | store % | GiB/s | load p50 ms | load p99 ms | store p50 ms |")
    out.append("|---|---|---|---|---|---|---|")
    for fs, name in FS:
        for w in (4, 16):
            for x in (0.2, 0.5):
                vals = {}
                for lp in (0, 1):
                    rs = []
                    for b in (0, 1):
                        d = load(os.path.join(L, "%s-lp%d-w%d-b%d" % (SHORT[fs], lp, w, b), "ratio", "ratio.json"))
                        rs += [r for r in (d or {}).get("runs", []) if r["frac"] == x and "failed" not in r]
                    vals[lp] = rs
                if not vals[0] or not vals[1]:
                    continue

                def pair(key, nd=0):
                    return "%s -> %s" % (f(med(r[key] for r in vals[0]), nd), f(med(r[key] for r in vals[1]), nd))

                out.append("| %s | %d | %d | %s | %s | %s | %s |" % (
                    name, w, round(x * 100), pair("total_gibps", 2), pair("load_p50_ms"),
                    pair("load_p99_ms"), pair("store_p50_ms")))
    out.append("")


def extreme_table(L, out):
    out.append("## Eviction and extremes (manifest_fs, 80 % store)\n")
    out.append("| FS | run | store GiB/s | load GiB/s | hit | store p99 ms | failed store batches | errors | stuck |")
    out.append("|---|---|---|---|---|---|---|---|---|")
    for fs, name in FS:
        for run in ("dropstorm", "seg64m", "seg1g", "quota"):
            d = load(os.path.join(L, "%s-%s" % (SHORT[fs], run), "ratio", "ratio.json"))
            for r in (d or {}).get("runs", []):
                out.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                    name, run, f(r.get("store_gibps")), f(r.get("load_gibps")), f(r.get("hit"), 3),
                    f(r.get("store_p99_ms"), 0), r.get("counts", {}).get("store_fail"),
                    r.get("n_errors"), r.get("stuck")))
    out.append("")


def cap_table(L, out):
    out.append("## Live-set sensitivity (1 MiB objects)\n")
    out.append("| FS | GiB/instance | entries per reader | B/entry | visible after fill s | restart to all visible s | lookup p50/p99 ms | store p99 / max ms |")
    out.append("|---|---|---|---|---|---|---|---|")
    for fs, name in FS:
        for d in load(os.path.join(L, SHORT[fs], "capsweep", "capsweep.json")) or []:
            if "failed" in d:
                out.append("| %s | %s | failed |" % (name, d["size_gib"]))
                continue
            st = d["fill_store_ms"].values()
            out.append("| %s | %d | %d | %.0f | %s | %s | %s/%s | %s / %s |" % (
                name, d["size_gib"], d["entries_total"], d["index_bytes_per_entry"],
                f(d["catchup_after_fill_s"]), f(d["restart_to_all_visible_s"]),
                f(d["lookup"]["p50"]), f(d["lookup"]["p99"]),
                f(max(v["store_p99_ms"] for v in st), 0), f(max(v["store_max_ms"] for v in st), 0)))
    out.append("")


def refresh_table(L, out):
    out.append("## Refresh periods (manifest_fs; idle cost of 4 instances, time-to-visible)\n")
    out.append("| FS | refresh_ms | miss_refresh_ms | server ops/s idle | CPU cores/node idle | visible s (med/max) |")
    out.append("|---|---|---|---|---|---|")
    for fs, name in FS:
        for r in load(os.path.join(L, SHORT[fs], "refresh", "refresh.json")) or []:
            if "failed" in r:
                continue
            out.append("| %s | %d | %d | %s | %s | %s/%s |" % (
                name, r["refresh_ms"], r["miss_refresh_ms"],
                ", ".join("%s %s" % kv for kv in r["idle"]["srv_per_s"].items()),
                f(r["idle"]["cpu_cores_per_node"], 3),
                f(r["vis"]["visible_s_med"], 3), f(r["vis"]["visible_s_max"], 3)))
    out.append("")


def replay_table(L, out):
    out.append("## Serving replay through 4 LMCache MP servers (shared prefixes, random routing)\n")
    out.append("| FS | adapter | req/s | prefix hit (seen) | from other server | other server by age 0-1/1-5/5-30/30+ s | lookup p50/p99 ms | retrieve p50/p99 ms |")
    out.append("|---|---|---|---|---|---|---|---|")
    for fs, name in FS:
        d = load(os.path.join(L, SHORT[fs], "replay", "replay.json"))
        for k, r in ((d or {}).get("res") or {}).items():
            if "failed" in r:
                out.append("| %s | %s | failed: %s |" % (name, LABEL.get(k, k), r["failed"][:80]))
                continue
            ages = " / ".join("%s (%d)" % (f(r[a][0], 3), r[a][1]) for a in sorted(x for x in r if x.startswith("hit_other_age")))
            out.append("| %s | %s | %s | %s | %s | %s | %s/%s | %s/%s |" % (
                name, LABEL.get(k, k), r["req_per_s"], f(r["prefix_hit_seen"], 3), f(r["prefix_hit_other_server"], 3), ages,
                f(r["lookup_p50_ms"]), f(r["lookup_p99_ms"]), f(r["retrieve_p50_ms"]), f(r["retrieve_p99_ms"])))
    out.append("")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--logs", default=os.path.join(os.environ.get("LMC_WORK", "/var/tmp/lmcmatrix"), "logs"))
    a = ap.parse_args()
    out: list = []
    for fn in (ratio_table, mixed_table, mdload_table, conc_table, loadprio_table,
               extreme_table, cap_table, refresh_table, replay_table):
        try:
            fn(a.logs, out)
        except Exception as e:  # noqa: BLE001 - one broken section must not hide the rest
            out.append("(%s failed: %r)\n" % (fn.__name__, e))
    print("\n".join(out))


if __name__ == "__main__":
    main()
