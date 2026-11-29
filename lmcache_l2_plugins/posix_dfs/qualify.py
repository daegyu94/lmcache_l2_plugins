# SPDX-License-Identifier: Apache-2.0
"""Check, from several clients at once, that a mount meets the posix_dfs contract.

Start the same command on every client within ``--wait-s`` of each other,
each with its own ``--node`` (no root needed; clocks are never compared)::

    python -m lmcache_l2_plugins.posix_dfs.qualify \\
        --dir /mnt/dfs/lmcache-l2-qualify --node a --nodes 2

The clients talk only through files in ``--dir``, sized like a pool's: each
holds an fcntl lock on its 8 KiB ``<node>.super``; in rounds it writes block
``k`` of its preallocated ``<node>.log`` (as a manifest append does), then
overwrites block 0 of ``<node>.super`` with ``k`` (as a heartbeat does), all
with O_DIRECT and ``fdatasync``. Block 0 also echoes the highest round
seen from every other client through fds held open for the whole run.

Measured on each client, against every other one:

- ``lock``: ``F_GETLK`` sees the other client's lock (contract 1);
- ``rtt``: from overwriting block 0 with ``k`` until every other client has
  echoed ``k``, on this client's clock. It bounds held-fd visibility of an
  overwrite in both directions plus one polling interval (contract 3);
- ``append_lag``: how long block ``k`` stays invisible through the held fd
  after block 0 already shows ``k`` (contract 3 for the log).

PASS needs O_DIRECT, every lock seen, at least one round, and max ``rtt`` and
max ``append_lag`` below ``0.1 x --grace-s``. A pass is evidence for this
mount, these clients and this load only.
"""

# Standard
from __future__ import annotations
import argparse
import errno
import fcntl
import json
import os
import struct
import sys
import time

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.format import BLOCK
from lmcache_l2_plugins.posix_dfs.peers import lock_visible

MAGIC = b"DFSQ"
_APPEND = struct.Struct("<4sQ")


def _seal_json(obj: dict) -> bytes:
    body = json.dumps(obj).encode()
    if len(body) > BLOCK - 64:
        raise ValueError("too many nodes for one block")
    return fmt.seal(body)


def _read_block(fd: int, no: int) -> memoryview | None:
    buf = fmt.aligned_buffer(BLOCK)
    if os.preadv(fd, [buf], no * BLOCK) != BLOCK:
        return None
    return fmt.unseal(buf)


def _write_block(fd: int, no: int, block: bytes) -> None:
    buf = fmt.aligned_buffer(BLOCK)
    buf[:] = block
    fmt.pwrite_full(fd, [buf], no * BLOCK, BLOCK)
    os.fdatasync(fd)


def _beat(fd: int) -> dict | None:
    body = _read_block(fd, 0)
    if body is None:
        return None
    obj = json.loads(bytes(body).rstrip(b"\0"))
    return obj if obj.get("magic") == MAGIC.decode() else None


def _appended(fd: int, k: int) -> bool:
    body = _read_block(fd, k)
    return body is not None and _APPEND.unpack_from(body) == (MAGIC, k)


def run(args: argparse.Namespace) -> dict:
    """Run one client of the check; returns its report (``pass`` and details)."""
    rounds_max = int(args.seconds * 1000 / args.interval_ms) + 2
    os.makedirs(args.dir, exist_ok=True)
    base = os.path.join(args.dir, args.node)
    rep: dict = {"node": args.node, "pass": False, "peers": {}}
    try:
        # The sizes of a pool's super (2 blocks) and of a preallocated log:
        # some clients cache small files whole.
        fd = fmt.open_file(base + ".super", os.O_RDWR | os.O_CREAT)
        log_fd = fmt.open_file(base + ".log", os.O_RDWR | os.O_CREAT)
        fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.ftruncate(fd, 2 * BLOCK)
        os.ftruncate(log_fd, (rounds_max + 1) * BLOCK)
        fmt.probe_direct(fd, BLOCK)
    except OSError as err:
        rep["error"] = (
            "O_DIRECT does not work" if err.errno == errno.EINVAL else str(err)
        )
        return rep
    k, sent_at = 0, time.monotonic()
    seen: dict[str, int] = {}
    _write_block(fd, 0, _seal_json({"magic": MAGIC.decode(), "k": 0, "seen": seen}))
    held: dict[str, tuple[int, int]] = {}
    deadline = time.monotonic() + args.wait_s
    while len(held) < args.nodes - 1:
        for name in sorted(os.listdir(args.dir)):
            p = name[: -len(".super")]
            if name.endswith(".super") and p != args.node and p not in held:
                pb = os.path.join(args.dir, p)
                held[p] = (
                    fmt.open_file(pb + ".super", os.O_RDONLY),
                    fmt.open_file(pb + ".log", os.O_RDONLY),
                )
        if time.monotonic() > deadline:
            rep["error"] = "found %d of %d other clients" % (len(held), args.nodes - 1)
            return rep
        time.sleep(0.05)
    stats = {p: {"lock": None, "rtt_s": [], "append_lag_s": 0.0} for p in held}
    pending: dict[str, tuple[int, float]] = {}
    end = time.monotonic() + args.seconds
    while time.monotonic() < end and k < rounds_max:
        now = time.monotonic()
        echoed = True
        for p, (pfd, plog) in held.items():
            beat = _beat(pfd)
            if beat is None:
                echoed = False
                continue
            if beat["k"] > seen.get(p, -1):
                seen[p] = beat["k"]
                if beat["k"] > 0 and p not in pending:
                    pending[p] = (beat["k"], now)
            if p in pending:
                pk, t0 = pending[p]
                if _appended(plog, pk):
                    del pending[p]
                    stats[p]["append_lag_s"] = max(stats[p]["append_lag_s"], now - t0)
            if beat["seen"].get(args.node, -1) < k:
                echoed = False
        if echoed:
            if k > 0:
                for p in held:
                    stats[p]["rtt_s"].append(now - sent_at)
            if k == 1:  # every client is in its loop, so each holds its lock
                for p, (pfd, _) in held.items():
                    stats[p]["lock"] = lock_visible(pfd)
            k += 1
            _write_block(log_fd, k, fmt.seal(_APPEND.pack(MAGIC, k)))
            sent_at = time.monotonic()
        msg = {"magic": MAGIC.decode(), "k": k, "seen": seen}
        _write_block(fd, 0, _seal_json(msg))
        time.sleep(args.interval_ms / 1000)
    for p, (_, t0) in pending.items():
        stats[p]["append_lag_s"] = max(stats[p]["append_lag_s"], time.monotonic() - t0)
    for fds in held.values():
        for f in fds:
            os.close(f)
    os.close(log_fd)
    os.close(fd)
    bound = 0.1 * args.grace_s
    ok = k > 1
    for p, s in stats.items():
        rtts = sorted(s.pop("rtt_s"))
        s["rounds"] = len(rtts)
        s["rtt_max_s"] = round(rtts[-1], 4) if rtts else None
        s["rtt_p50_s"] = round(rtts[len(rtts) // 2], 4) if rtts else None
        s["append_lag_s"] = round(s["append_lag_s"], 4)
        ok = ok and s["lock"] is True and bool(rtts) and rtts[-1] < bound
        ok = ok and s["append_lag_s"] < bound
        rep["peers"][p] = s
    rep.update({"pass": ok, "bound_s": bound, "rounds": max(k - 1, 0)})
    return rep


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point; exit status 0 on PASS, 1 otherwise."""
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dir", required=True, help="empty directory on the mount")
    ap.add_argument("--node", required=True, help="unique name of this client")
    ap.add_argument("--nodes", type=int, required=True, help="clients taking part")
    ap.add_argument("--seconds", type=float, default=30.0)
    ap.add_argument("--interval-ms", type=float, default=20.0)
    ap.add_argument("--grace-s", type=float, default=5.0, help="the pools' grace_s")
    ap.add_argument("--wait-s", type=float, default=60.0, help="wait for the others")
    args = ap.parse_args(argv)
    if args.nodes < 2:
        ap.error("--nodes must be at least 2")
    rep = run(args)
    print(json.dumps(rep))
    print("PASS" if rep["pass"] else "FAIL", file=sys.stderr)
    return 0 if rep["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
