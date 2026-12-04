# SPDX-License-Identifier: Apache-2.0
"""Crafted corruptions of manifest_fs objects: which payload check catches what.

Per object size and kind (a fresh namespace each): n1 stores ``--n`` objects
(l2_agent put), reads their index entries, closes; the driver modifies each
object on the filesystem, then evaluates the modified bytes against the PUT
entry: would a CRC-only reader accept them, an XXH3-only reader, the plugin's
checks (length + both)? Then n1 reopens and loads every object (wrong / miss,
and whether the failed key was removed: self-heal).

Kinds (positions random per object):
- bit: one random bit flipped.
- replace: the whole object replaced by another object's bytes.
- crc: CRC32-preserving. In a random 64-byte region, 1-3 random bits flip and
  bits of the region's last 5 bytes are chosen (GF(2) solve) so the CRC
  register difference is zero at the region's end: CRC32(M || payload) is
  unchanged (CRC is affine over GF(2) for equal-length inputs).
- xxh: XXH3-preserving. XXH3's accumulate adds lane value v to acc[i^1] and
  (lo32(v ^ s) * hi32(v ^ s)) to acc[i]: with lo32(v) = lo32(s) the product
  is 0 whatever the high half. Two lanes i of different stripes in one block
  get that low half (stored content), and bit b of their high halves is 0 in
  one and 1 in the other; flipping both on disk adds +2^b and -2^b to the
  same accumulator before the block's scramble: XXH3-128 is unchanged. Offsets
  count in M || payload (M: the 64-byte identity prefix, format._SEED).
Each crafted corruption is verified before it is written (CRC or XXH3 equal,
bytes different), on the bytes read back from the filesystem afterwards too.

usage: crafted.py --fs NAME [--sizes-mb 4,8,16,32] [--kinds bit,replace,crc,xxh] [--n 100]
"""

# Standard
import argparse
import json
import os
import random
import subprocess
import time
import zlib

# Third Party
import xxhash
from l2_agent import patched
from perf import adapter
from settings import LOGS, MNT
from vis import Agent

from lmcache_l2_plugins.manifest_fs import format as fmt

# XXH3 default secret (kSecret, xxhash.h; twox-hash DEFAULT_SECRET_RAW).
KSECRET = bytes.fromhex(
    "b8fe6c3923a44bbe7c01812cf721ad1cded46de9839097db7240a4a4b7b3671f"
    "cb79e64eccc0e578825ad07dccff7221b8084674f743248ee03590e6813a264c"
    "3c2852bb91c300cb88d0658b1b532ea371644897a20df94e3819ef46a9deacd8"
    "a8fa763fe39c343ff9dcbbc7c70b4f1d8a51e04bcdb45931c89f7ec9d9787364"
    "eac5ac8334d3ebc3c581a0fffa1363eb170ddd51b7f0da49d316552629d4689e"
    "2b16be587d47a1fc8ff8b8d17ad031ce45cb3a8f95160428afd7fbcabb4b407e")
assert len(KSECRET) == 192
MLEN = fmt._SEED.size  # 64
STRIPE, BLOCK_BYTES = 64, 1024  # 16 stripes per block with the 192-byte secret


def crc_flips(L: int, rng: random.Random) -> list:
    """[(byte, mask)] whose XOR leaves CRC32 of any L-byte payload unchanged."""
    R = 64
    s = rng.randrange(0, L - R)
    zero = bytes(R)
    z = zlib.crc32(zero)

    def delta(j: int, mask: int) -> int:
        b = bytearray(R)
        b[j] = mask
        return zlib.crc32(b) ^ z

    while True:
        flips = {(j, 1 << rng.randrange(8)) for j in rng.sample(range(R - 5), rng.randint(1, 3))}
        target = 0
        for j, m in flips:
            target ^= delta(j, m)
        # GF(2) elimination over the 40 fixup bits: pivot -> (vector, chosen set)
        basis: dict = {}
        for j in range(R - 5, R):
            for t in range(8):
                v, used = delta(j, 1 << t), {(j, 1 << t)}
                while v:
                    p = v.bit_length() - 1
                    if p not in basis:
                        basis[p] = (v, used)
                        break
                    v ^= basis[p][0]
                    used = used ^ basis[p][1]
        v, used = target, set()
        while v:
            p = v.bit_length() - 1
            if p not in basis:
                break
            v ^= basis[p][0]
            used ^= basis[p][1]
        if v == 0:
            out: dict = {}
            for j, m in list(flips) + list(used):
                out[s + j] = out.get(s + j, 0) ^ m
            return [(j, m) for j, m in sorted(out.items()) if m]


def xxh_craft(L: int, rng: random.Random, data: bytes) -> tuple:
    """(patches for the stored content, [(byte, mask)] flipped on disk)."""
    nblocks = (MLEN + L - 1) // BLOCK_BYTES
    k = rng.randrange(1, nblocks - 1)  # a full block, not the last
    n1, n2 = rng.sample(range(16), 2)
    i, b = rng.randrange(8), rng.randrange(32)
    patches, flips = [], []
    for n, bit in ((n1, 0), (n2, 1)):
        p = k * BLOCK_BYTES + n * STRIPE + 8 * i - MLEN
        sec = n * 8 + 8 * i  # secret offset of this stripe's lane i
        hb, mask = p + 4 + b // 8, 1 << (b % 8)
        byte = data[hb] | mask if bit else data[hb] & ~mask
        patches += [[p, KSECRET[sec:sec + 4].hex()], [hb, "%02x" % byte]]
        flips.append((hb, mask))
    return patches, flips


def checks(data: bytes, e: dict) -> tuple:
    """(crc equal, xxh3 equal) of ``data`` as the payload of entry ``e``."""
    crc, dig = fmt.payload_checks(data, tuple(e["seg"]), e["off"], bytes.fromhex(e["khash"]),
                                  e["length"], e["fmt_fp"])
    return crc == e["crc"], dig.hex() == e["digest"]


def cell(size_mb: int, kind: str, a, logdir: str) -> dict:
    size, n = size_mb << 20, a.n
    ns = "crafted_%dm_%s_%d" % (size_mb, kind, int(time.time() * 1000))
    nsdir = os.path.join(MNT + "/n1", ns)
    os.makedirs(nsdir)
    real = os.path.realpath(nsdir) + "/"
    cfg = adapter("manifest_fs", 1, ns, round(n * size * 1.5 / (1 << 30) + 1, 1))
    rng = random.Random("%d/%s/%d" % (size_mb, kind, a.seed))
    patches, flips = {}, {}
    for i in range(n):
        if kind == "bit":
            flips[i] = [(rng.randrange(size), 1 << rng.randrange(8))]
        elif kind == "crc":
            flips[i] = crc_flips(size, rng)
        elif kind == "xxh":
            patches[str(i)], flips[i] = xxh_craft(size, rng, patched(i, 0, size, None))
    rows: list = []

    def open_agent(label: str) -> Agent:
        ag = Agent(1, os.path.join(logdir, "%s_%s.log" % (ns, label)))
        ag.call("open", cfg=cfg, size=size, keys=2 * a.batch, align=size)
        return ag

    try:
        ag = open_agent("a")
        try:
            for off in range(0, n, a.batch):
                if not ag.call("put", off=off, n=min(a.batch, n - off), patches=patches)["ok"]:
                    raise RuntimeError("put failed at %d" % off)
            ents: dict = {}
            for off in range(0, n, a.batch):
                ents.update({int(k): v for k, v in ag.call("mfs_entries", off=off, n=min(a.batch, n - off)).items()})
        finally:
            ag.close()
        for i in range(n):
            e = ents[i]
            assert os.path.realpath(e["path"]).startswith(real), e["path"]  # only this namespace
            stored = patched(i, 0, size, patches)
            with open(e["path"], "r+b") as f:
                f.seek(e["off"])
                assert f.read(size) == stored, "object %d not at its entry" % i
                assert checks(stored, e) == (True, True)
                if kind == "replace":
                    new = patched((i + 1) % n, 0, size, patches)
                    f.seek(e["off"])
                    f.write(new)
                else:
                    buf = bytearray(stored)
                    for j, m in flips[i]:
                        buf[j] ^= m
                        f.seek(e["off"] + j)
                        f.write(bytes([buf[j]]))
                    new = bytes(buf)
                f.flush()
                os.fsync(f.fileno())
                f.seek(e["off"])
                disk = f.read(fmt.round_up(size, fmt.BLOCK))
            assert disk[:size] == new and new != stored
            crc_ok, xxh_ok = checks(disk[:size], e) if len(disk) >= size else (False, False)
            if kind == "crc":
                assert crc_ok, "crafted CRC collision failed (object %d)" % i
            if kind == "xxh":
                assert xxh_ok, "crafted XXH3 collision failed (object %d)" % i
            rows.append({"crc_accepts": crc_ok, "xxh_accepts": xxh_ok,
                         "both_accept": crc_ok and xxh_ok and len(disk) >= fmt.round_up(size, fmt.BLOCK)})
        ag = open_agent("b")
        try:
            got = {k: set() for k in ("hit", "ok", "wrong", "load_miss")}
            again = set()
            for off in range(0, n, a.batch):
                r = ag.call("check", off=off, n=min(a.batch, n - off), patches=patches)
                for k in got:
                    got[k].update(r[k])
            for off in range(0, n, a.batch):
                again.update(ag.call("check", off=off, n=min(a.batch, n - off), patches=patches)["hit"])
        finally:
            ag.close()
        for i, row in enumerate(rows):
            row["plugin"] = ("ok" if i in got["ok"] else "wrong" if i in got["wrong"]
                             else "miss" if i in got["load_miss"] else "absent")
            row["healed"] = row["plugin"] == "miss" and i not in again
    finally:
        subprocess.run(["rm", "-rf", nsdir])
    s = {"size_mb": size_mb, "kind": kind, "n": n}
    for k in ("crc_accepts", "xxh_accepts", "both_accept", "healed"):
        s[k] = sum(1 for r in rows if r[k])
    for k in ("wrong", "miss", "ok", "absent"):
        s["plugin_" + k] = sum(1 for r in rows if r["plugin"] == k)
    return s


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--sizes-mb", default="4,8,16,32")
    ap.add_argument("--kinds", default="bit,replace,crc,xxh")
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--batch", type=int, default=10)
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    logdir = os.path.join(LOGS, a.fs, "crafted")
    os.makedirs(logdir, exist_ok=True)
    res = []
    for mb in [int(x) for x in a.sizes_mb.split(",")]:
        for kind in a.kinds.split(","):
            try:
                r = cell(mb, kind, a, logdir)
            except Exception as e:  # noqa: BLE001 - a failed cell is a result
                r = {"size_mb": mb, "kind": kind, "failed": repr(e)[:400]}
            res.append(r)
            print("CR", json.dumps(r), flush=True)
            with open(os.path.join(logdir, "crafted.json"), "w") as f:
                json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
