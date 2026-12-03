# SPDX-License-Identifier: Apache-2.0
"""F3 crash seeds: SIGKILL the writer, reopen the image with the engine.

``diff/crash_writer.py`` runs in a subprocess against a sparse two-device
pool and kills itself (SIGKILL) a few milliseconds after an operation
starts: during a store, a split-object store, a delete, a segment release
(reclaim) and the clean marker; right after an acknowledged record or
tombstone; and once the reclaimer is idle after evicting two-rank gangs
(``release_settled``: the dropped siblings' tombstones must keep every
chunk whole or gone on reopen). One more image tears the payload of the
newest record after a crash (a power-loss model).

Each crashed image is copied and reopened. Every load must return exactly
the bytes of a version the writer stored (never a torn payload);
acknowledged stores survive, acknowledged deletes stay deleted, and a later
acknowledged re-store wins.

``KVLOG_CRASH_DELAYS`` (comma list of ms, default ``0,2``) adds delay
seeds.
"""

# Standard
from importlib import util
from pathlib import Path
import json
import os
import shutil
import signal
import subprocess
import sys

# Third Party
from lmcache.v1.distributed.api import ObjectKey
from lmcache.v1.distributed.key_codec import encode_storage_key
import pytest

native = pytest.importorskip("kvlog_native")

DIFF = Path(__file__).parent / "diff"
_spec = util.spec_from_file_location("kvlog_diff_engines", DIFF / "engines.py")
E = util.module_from_spec(_spec)
_spec.loader.exec_module(E)

DEVICES = 2
SEGMENTS = 6
MIB = 1 << 20
WATERMARKS = {"reclaim_low_watermark": 0.30, "reclaim_high_watermark": 0.45}
# The writer stops storing at the reclaim trigger, so every image keeps a
# free segment; the reopen must not reclaim while its loads are compared.
REOPEN_WATERMARKS = {"reclaim_low_watermark": 0.10, "reclaim_high_watermark": 0.15}
DELAYS = [int(x) for x in os.environ.get("KVLOG_CRASH_DELAYS", "0,2").split(",")]

TIMED = ["store", "pieces", "delete", "release", "clean"]
ACKED = ["record", "tombstone"]  # killed right after the acknowledgement

CASES = (
    [("rust", "delay", s, d) for s in TIMED for d in DELAYS]
    + [("rust", "delay", s, 0) for s in ACKED]
    + [("rust", "delay", "release_settled", 0)]
)
# Newest-record payload torn after the crash (power loss).
TORN = [("rust", "delay", "record", 0)]


def _cid(case) -> str:
    return "-".join(map(str, case))


def _key(tag: str, chunk: int, rank: int = 0, world: int = 1) -> str:
    h = (tag + "/" + str(chunk)).encode().ljust(32, b"\0")[:32]
    return encode_storage_key(
        ObjectKey(
            chunk_hash=h,
            model_name="m",
            kv_rank=ObjectKey.ComputeKVRank(world, rank, world, rank),
            object_group_id=0,
        )
    )


def _spec_for(case, root: Path) -> dict:
    engine, mode, scenario, delay = case
    paths = E.make_devices(root / "pool", DEVICES, SEGMENTS)
    # Two ranks of 16 chunks; chunk sizes are unaligned.
    base = [
        [_key("base", c, r, 2), 300001 + 4097 * c] for c in range(16) for r in range(2)
    ]
    doomed = [k for c in range(0, 16, 3) for k in (base[2 * c][0], base[2 * c + 1][0])]
    return {
        "scenario": scenario,
        "mode": mode,
        "delay_ms": delay,
        "journal": str(root / "journal"),
        "config": E.config(paths, io_threads_per_device=2, **WATERMARKS),
        "base": base,
        "batch": [[_key("batch", c), MIB + 4097] for c in range(48)]
        if scenario != "pieces"
        # Split in two pieces, one per device (``piece_sizes``).
        else [[_key("piece", c), 20 * MIB + 4097 * c] for c in range(4)],
        "delete": doomed,
        "restore": [[k, 200000 + 13] for k in doomed[:4]],
        "pressure": [[_key("p", c), MIB + 4097] for c in range(400)],
    }


@pytest.fixture(scope="module")
def crashed(tmp_path_factory):
    """Run every writer in parallel; ``case -> (root, spec, journal)``.

    A writer that did not die by SIGKILL maps to its exit code and stderr.
    """
    work = tmp_path_factory.mktemp("crash")
    try:
        procs = {}
        for case in CASES:
            root = work / _cid(case)
            root.mkdir()
            spec = _spec_for(case, root)
            (root / "spec.json").write_text(json.dumps(spec))
            with open(root / "stderr", "wb") as err:
                procs[case] = (
                    root,
                    spec,
                    subprocess.Popen(
                        [
                            sys.executable,
                            str(DIFF / "crash_writer.py"),
                            case[0],
                            "spec.json",
                        ],
                        cwd=root,
                        stdout=subprocess.DEVNULL,
                        stderr=err,
                    ),
                )
        out = {}
        for case, (root, spec, p) in procs.items():
            rc = p.wait(timeout=240)
            if rc != -signal.SIGKILL:
                out[case] = (rc, (root / "stderr").read_text()[-2000:])
                continue
            lines = (root / "journal").read_text().splitlines()
            out[case] = (root, spec, [json.loads(x) for x in lines])
        yield out
    finally:
        shutil.rmtree(work, ignore_errors=True)  # the images are large


def _copy(src: Path, dst: Path) -> list[str]:
    """Copy the sparse device files of ``src`` into a fresh ``dst``."""
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir()
    paths = []
    for i in range(DEVICES):
        f = src / f"dev{i}"
        subprocess.run(["cp", "--sparse=always", str(f), str(dst)], check=True)
        paths.append(str(dst / f"dev{i}"))
    return paths


def _reopen(engine: str, paths: list[str]):
    """Recover ``paths`` with ``engine``; live set, loads, and torn drops."""
    cfg = E.config(paths, format_if_empty=False, **REOPEN_WATERMARKS)
    e = E.ENGINES[engine](cfg)
    try:
        live = e.live()
        keys = sorted(live)
        hits, data = [], []
        for i in range(0, len(keys), 32):
            part = keys[i : i + 32]
            h, d = e.load(part, [live[k] for k in part])
            hits += h
            data += d
        after = e.live()
        stats = e.status()["stats"]
        assert not stats["reclaimed_segments"], f"{engine} reclaimed on reopen"
        torn = stats["torn_dropped"]
    finally:
        e.close()
    return live, dict(zip(keys, zip(hits, data, strict=True), strict=True)), after, torn


def _versions(journal) -> dict[str, set[int]]:
    """Every version of each key the writer submitted."""
    out: dict[str, set[int]] = {}
    for j in journal:
        if "version" in j:
            for k in j["keys"]:
                out.setdefault(k, set()).add(j["version"])
    return out


def _expectations(spec, journal) -> tuple[dict[str, int], set[str]]:
    """``(must be live -> version, must be absent)`` from acknowledged steps."""
    must: dict[str, int] = {}
    gone: set[str] = set()
    for j in journal:
        if j["kind"] == "stored" and j["ok"]:
            for k in j["keys"]:
                must[k] = j["version"]
                gone.discard(k)
        elif j["kind"] == "delete_started":
            for k in j["keys"]:
                must.pop(k, None)  # in flight at the kill: either outcome
        elif j["kind"] == "deleted":
            for k in j["keys"]:
                must.pop(k, None)
                gone.add(k)
    if spec["scenario"].startswith("release"):
        must = {}  # reclaim may evict anything stored
    return must, gone


def _check(spec, journal, pool: Path, label: str) -> None:
    sizes = {k: n for part in ("base", "batch", "pressure") for k, n in spec[part]}
    versions = _versions(journal)
    copy = pool.parent / f"{label}-rust"
    try:
        live, loads, _after, _torn = _reopen("rust", _copy(pool, copy))
    finally:
        shutil.rmtree(copy)
    for k, (hit, data) in loads.items():
        if hit:
            ok = any(data == E.payload(k, v, live[k]) for v in versions.get(k, ()))
            assert ok, f"{label}: served a torn or foreign payload {k}"
    must, gone = _expectations(spec, journal)
    for k, v in must.items():
        assert k in live and loads[k][0], f"{label}: acknowledged store {k} lost"
        size = sizes[k] if v == 1 else dict(spec["restore"])[k]
        assert loads[k][1] == E.payload(k, v, size), f"{label}: stale version of {k}"
    assert not gone & set(live), f"{label}: deleted keys came back"
    # The dropped siblings' tombstones keep every chunk whole or gone.
    whole = spec["scenario"] == "release_settled"
    if whole:
        base = [k for k, _ in spec["base"]]
        assert set(base) - set(live), f"{label}: reclaim evicted no base chunk"
        for c in range(0, len(base), 2):
            pair = {base[c], base[c + 1]} & set(live)
            assert len(pair) != 1, f"{label}: chunk {c // 2} came back half present"


@pytest.mark.parametrize("case", CASES, ids=_cid)
def test_crash_seed(crashed, case):
    assert len(crashed[case]) == 3, f"writer was not killed: {crashed[case]}"
    root, spec, journal = crashed[case]
    assert journal and journal[0]["kind"] == "open"
    _check(spec, journal, root / "pool", "crash")


def _scan(p: str) -> list:
    """Every record on device ``p``, leaving its clean marker as it was."""
    with open(p, "rb") as f:
        f.seek(E.CLEAN_OFFSET)
        marker = f.read(4096)
    dev = native.NativeV4Device(p, E.POOL, E.SEG, 0, 16384, False, False)
    records = dev.scan()
    del dev
    with open(p, "r+b") as f:  # the device rewrites the marker
        f.seek(E.CLEAN_OFFSET)
        f.write(marker)
    return records


def _tear_newest(paths: list[str]) -> str:
    """Zero 4 KiB in the middle of the newest record's payload."""
    best = None
    for slot, p in enumerate(paths):
        for seg, _ep, is_delete, _ident, seq, length, off, key in _scan(p):
            if not is_delete and (best is None or seq > best[0]):
                best = (seq, slot, seg, off, length, bytes(key).decode())
    _seq, slot, seg, off, length, key = best
    at = E.DATA_START + seg * E.SEG + off + 4096 + (length // 2) // 4096 * 4096
    with open(paths[slot], "r+b") as f:
        f.seek(at)
        f.write(bytes(4096))
    return key


@pytest.mark.parametrize("case", TORN, ids=_cid)
def test_crash_seed_torn_payload(crashed, case):
    assert len(crashed[case]) == 3, f"writer was not killed: {crashed[case]}"
    root, spec, journal = crashed[case]
    paths = _copy(root / "pool", root / "torn")
    key = _tear_newest(paths)
    # The torn key may not be served; everything else is checked as usual.
    journal = [
        {**j, "keys": [k for k in j["keys"] if k != key]} if "keys" in j else j
        for j in journal
    ]
    _check(spec, journal, root / "torn", "torn")
