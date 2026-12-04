# SPDX-License-Identifier: Apache-2.0
"""Corruption injection: does an adapter return modified bytes as a hit?

Per adapter and corruption kind (a fresh namespace each): n1 stores ``--n``
objects of known content (l2_agent put), loads them once (baseline), closes.
With no process open, the driver finds each object's bytes on the filesystem
(by content: every adapter writes an object contiguously at a 4 KiB-aligned
offset of a file under the namespace) and modifies them in place; object i
gets position start / middle / end by i % 3. Then n1 reopens and loads every
object twice: the first load is compared with the stored content, the second
lookup shows whether a failed key was removed (manifest_fs self-heal).

Kinds: none (control), bitflip (1 bit), flip3 (3 bits of one byte), burst32
(4 bytes inverted), zero4k (4 KiB block zeroed), truncate (file cut inside the
object; where a file holds several objects only its last object is cut, so
the others stay intact), replace (another object's bytes), rollback (an
earlier version of the same key; the key is rewritten by a second put or,
if the adapter ignores that, by delete + put; skipped if neither is served).

usage: biterr.py --fs NAME [--kinds ...] [--corr ...] [--n 210] [--n-mfs 1002] [--size-kb 8192]
"""

# Standard
import argparse
import json
import mmap
import os
import subprocess
import time

# Third Party
from l2_agent import content
from perf import adapter
from settings import LOGS, MNT
from vis import Agent

POS = ("start", "middle", "end")
CORR = ("none", "bitflip", "flip3", "burst32", "zero4k", "truncate", "replace", "rollback")
SIG = 64
PAGE = 4096


def locate(nsdir: str, want: dict, size: int) -> dict:
    """idx -> (path, offset) of the files holding each object's bytes; ``want``
    maps idx -> version. Candidates: every 4 KiB-aligned offset."""
    sig = {content(i, v, SIG): i for i, v in want.items()}
    out: dict = {}
    for d, _, files in os.walk(nsdir):
        for f in files:
            path = os.path.join(d, f)
            if os.path.getsize(path) < size:
                continue
            with open(path, "rb") as fh, mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ) as mm:
                for off in range(0, len(mm) - size + 1, PAGE):
                    i = sig.get(mm[off:off + SIG])
                    if i is not None and i not in out and mm[off:off + size] == content(i, want[i], size):
                        out[i] = (path, off)
    return out


def corrupt(kind: str, pos: str, path: str, base: int, size: int, idx: int, other: bytes) -> None:
    """Modify the object at ``path``:``base`` (``other``: the replacement bytes)."""
    fd = os.open(path, os.O_RDWR)
    try:
        if kind in ("bitflip", "flip3", "burst32"):
            width = 4 if kind == "burst32" else 1
            p = {"start": 0, "middle": size // 2, "end": size - width}[pos]
            old = os.pread(fd, width, base + p)
            mask = {"bitflip": 1 << (idx % 8), "flip3": 0b10101, "burst32": 0xFF}[kind]
            os.pwrite(fd, bytes(b ^ mask for b in old), base + p)
        elif kind == "zero4k":
            p = {"start": 0, "middle": size // 2 // PAGE * PAGE, "end": size - PAGE}[pos]
            os.pwrite(fd, bytes(PAGE), base + p)
        elif kind == "truncate":
            os.ftruncate(fd, base + {"start": 0, "middle": size // 2, "end": size - 1}[pos])
        elif kind in ("replace", "rollback"):
            os.pwrite(fd, other, base)
        os.fsync(fd)
    finally:
        os.close(fd)


def attribute(e: dict) -> str:
    """Which manifest_fs check rejects the bytes now at entry ``e``: length
    (short read), both, crc_only, xxh3_only or neither (would be accepted)."""
    from lmcache_l2_plugins.manifest_fs import format as fmt

    alloc = fmt.round_up(e["length"], PAGE)
    with open(e["path"], "rb") as f:
        f.seek(e["off"])
        data = f.read(alloc)
    if len(data) < alloc:
        return "length"
    crc, dig = fmt.payload_checks(data[: e["length"]], tuple(e["seg"]), e["off"],
                                  bytes.fromhex(e["khash"]), e["length"], e["fmt_fp"])
    return {(True, True): "both", (True, False): "crc_only", (False, True): "xxh3_only",
            (False, False): "neither"}[(crc != e["crc"], dig.hex() != e["digest"])]


def check_all(ag: Agent, n: int, batch: int, version: int) -> dict:
    out: dict = {"hit": set(), "ok": set(), "wrong": set(), "load_miss": set()}
    for off in range(0, n, batch):
        r = ag.call("check", off=off, n=min(batch, n - off), version=version)
        for k in out:
            out[k].update(r[k])
    return out


def cell(kind: str, corr: str, a, logdir: str) -> dict:
    ns = "biterr_%s_%s_%d" % (kind, corr, int(time.time() * 1000))
    nsdir = os.path.join(MNT + "/n1", ns)
    os.makedirs(nsdir)
    size, n = a.size_kb * 1024, a.n_mfs if kind == "manifest_fs" else a.n
    ver = 1 if corr == "rollback" else 0
    # Capacity: every version stored, with room (no eviction during the cell).
    cap = a.cap_gb or round(n * size * (ver + 1) * 1.5 / (1 << 30) + 1, 1)
    cfg = adapter(kind, 1, ns, cap, pool_size=2 * n + 16)
    real = os.path.realpath(nsdir) + "/"
    res: dict = {"adapter": kind, "corr": corr, "n": n}

    def open_agent(label: str) -> Agent:
        ag = Agent(1, os.path.join(logdir, "%s_%s.log" % (ns, label)))
        ag.call("open", cfg=cfg, size=size, keys=2 * a.batch, align=a.align)
        return ag

    try:
        ag = open_agent("a")
        try:
            for v in range(ver + 1):
                for off in range(0, n, a.batch):
                    if not ag.call("put", off=off, n=min(a.batch, n - off), version=v)["ok"]:
                        raise RuntimeError("put failed at %d v%d" % (off, v))
            pre = check_all(ag, n, a.batch, ver)
            if ver and len(pre["ok"]) < n:  # a second put of a key is ignored: delete, then put
                res["rewrite"] = "delete+put (put alone served %d of %d)" % (len(pre["ok"]), n)
                for off in range(0, n, a.batch):
                    ag.call("drop", off=off, n=min(a.batch, n - off))
                time.sleep(1.0)  # deletes may complete asynchronously
                for off in range(0, n, a.batch):
                    if not ag.call("put", off=off, n=min(a.batch, n - off), version=1)["ok"]:
                        raise RuntimeError("re-put failed at %d" % off)
                pre = check_all(ag, n, a.batch, ver)
            ents: dict = {}
            if kind == "manifest_fs":
                for off in range(0, n, a.batch):
                    ents.update({int(k): v for k, v in ag.call("mfs_entries", off=off, n=min(a.batch, n - off)).items()})
        finally:
            ag.close()
        res["baseline_ok"] = len(pre["ok"])
        if corr == "rollback" and len(pre["ok"]) < n:
            res["skipped"] = "rewrite of a key not served (%d of %d loads return the new version)" % (
                len(pre["ok"]), n)
            return res
        where = locate(nsdir, {i: ver for i in range(n)}, size)
        res["located"] = len(where)
        if ents:  # the content search agrees with the index
            res["located_not_at_entry"] = sum(
                1 for i, (p, off) in where.items()
                if i not in ents or os.path.realpath(p) != os.path.realpath(ents[i]["path"]) or off != ents[i]["off"])
        bad: dict = {}  # idx -> position
        if corr == "truncate":
            last: dict = {}  # file -> idx of its last object
            for i, (p, off) in where.items():
                if p not in last or off > where[last[p]][1]:
                    last[p] = i
            targets = sorted(last.values())
        else:
            targets = [] if corr == "none" else sorted(where)
        for i in targets:
            path, off = where[i]
            assert os.path.realpath(path).startswith(real), path  # only this namespace
            pos = POS[i % 3] if corr not in ("replace", "rollback") else "all"
            other = content((i + 1) % n, 0, size) if corr == "replace" else content(i, 0, size)
            corrupt(corr, pos, path, off, size, i, other)
            bad[i] = pos
        if ents:  # what the checks see in the modified bytes
            res["checks"] = {}
            for i in bad:
                k = attribute(ents[i])
                res["checks"][k] = res["checks"].get(k, 0) + 1
        ag = open_agent("b")
        try:
            got = check_all(ag, n, a.batch, ver)
            again = check_all(ag, n, a.batch, ver)
        finally:
            ag.close()
        by: dict = {}
        for i in range(n):
            k = bad.get(i, "clean")
            c = by.setdefault(k, {"n": 0, "ok": 0, "wrong": 0, "load_miss": 0, "lookup_miss": 0, "healed": 0})
            c["n"] += 1
            if i not in got["hit"]:
                c["lookup_miss"] += 1
            elif i in got["ok"]:
                c["ok"] += 1
            elif i in got["wrong"]:
                c["wrong"] += 1
            else:
                c["load_miss"] += 1
                c["healed"] += i not in again["hit"]
        res["by_pos"] = by
        corrupted = [c for k, c in by.items() if k != "clean"]
        res["corrupted"] = {k: sum(c[k] for c in corrupted) for k in ("n", "ok", "wrong", "load_miss", "lookup_miss", "healed")}
        res["clean"] = by.get("clean")
    finally:
        subprocess.run(["rm", "-rf", nsdir])
    return res


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--kinds", default="fs_native,nixl_dyn,nixl_pool,manifest_fs")
    ap.add_argument("--corr", default=",".join(CORR))
    ap.add_argument("--n", type=int, default=210, help="objects per cell (positions round-robin)")
    ap.add_argument("--n-mfs", type=int, default=1002, help="--n for manifest_fs")
    ap.add_argument("--size-kb", type=int, default=8192)
    ap.add_argument("--batch", type=int, default=10)
    ap.add_argument("--align", type=int, default=0, help="L1 alignment (default: the object size)")
    ap.add_argument("--cap-gb", type=float, default=0.0, help="default: 1.5 x what a cell stores")
    a = ap.parse_args()
    a.align = a.align or a.size_kb * 1024  # a NIXL pool page holds one object
    logdir = os.path.join(LOGS, a.fs, "biterr")
    os.makedirs(logdir, exist_ok=True)
    res = []
    for kind in a.kinds.split(","):
        for corr in a.corr.split(","):
            try:
                r = cell(kind, corr, a, logdir)
            except Exception as e:  # noqa: BLE001 - a failed cell is a result
                r = {"adapter": kind, "corr": corr, "failed": repr(e)[:400]}
            res.append(r)
            print("BE", kind, corr, json.dumps(r), flush=True)
            with open(os.path.join(logdir, "biterr.json"), "w") as f:
                json.dump(res, f, indent=1)
    summary(res)


def summary(res: list) -> None:
    """One line per adapter x kind, then one per adapter (kinds other than none)."""
    tot: dict = {}
    for r in res:
        c = r.get("corrupted")
        if c is None:
            print("BE_KIND", r["adapter"], r["corr"], r.get("skipped") or r.get("failed") or "no corruption", flush=True)
            continue
        other = c["lookup_miss"] + c["ok"]
        line = "%d injections -> %d wrong (silently accepted), %d detected as a miss (%d self-healed), %d other (absent %d, unaffected %d); clean objects: %d wrong, %d missed of %d" % (
            c["n"], c["wrong"], c["load_miss"], c["healed"], other, c["lookup_miss"], c["ok"],
            (r["clean"] or {}).get("wrong", 0), (r["clean"] or {}).get("n", 0) - (r["clean"] or {}).get("ok", 0),
            (r["clean"] or {}).get("n", 0))
        if r.get("checks"):
            line += "; checks %s" % json.dumps(r["checks"], sort_keys=True)
        print("BE_KIND", r["adapter"], r["corr"], line, flush=True)
        if r["corr"] != "none":
            t = tot.setdefault(r["adapter"], {"n": 0, "wrong": 0, "load_miss": 0, "healed": 0, "other": 0, "checks": {}})
            for k in ("n", "wrong", "load_miss", "healed"):
                t[k] += c[k]
            t["other"] += other
            for k, v in (r.get("checks") or {}).items():
                t["checks"][k] = t["checks"].get(k, 0) + v
    for kind, t in tot.items():
        line = "%s: %d injections, %d wrong, %d misses (%d self-healed), %d other" % (
            kind, t["n"], t["wrong"], t["load_miss"], t["healed"], t["other"])
        if t["checks"]:
            ck = t["checks"]
            line += " (checks: CRC+XXH3 both %d, CRC only %d, XXH3 only %d, length %d, neither %d)" % tuple(
                ck.get(k, 0) for k in ("both", "crc_only", "xxh3_only", "length", "neither"))
        print("BE_SUMMARY", line, flush=True)


if __name__ == "__main__":
    main()
