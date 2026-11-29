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
- ``rtt``: from overwriting block 0 with ``k`` until that client's block 0
  echoes ``k``, on this client's clock. It bounds held-fd visibility of an
  overwrite in both directions, plus up to two polling intervals and the
  echo's ``fdatasync``, so it is conservative (contract 3);
- ``append_lag``: how long block ``k`` stays invisible through the held fd
  after block 0 already shows ``k`` (contract 3 for the log), in whole
  polling intervals (0 when it was visible at the first look).

Every block carries a random nonce of its run, so files left by an earlier
run never count as echoes. The measuring window opens when every client is
in its loop, so start skew up to ``--wait-s`` is fine.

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
import secrets
import struct
import sys
import time

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.format import BLOCK
from lmcache_l2_plugins.posix_dfs.peers import lock_visible

MAGIC = b"DFSQ"
MAX_NODES = 64
MAX_NAME = 32
_APPEND = struct.Struct("<4s8sQ")


def _seal_json(obj: dict) -> bytes:
    return fmt.seal(json.dumps(obj).encode())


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


def _appended(fd: int, nonce: str, k: int) -> bool:
    body = _read_block(fd, k)
    want = (MAGIC, bytes.fromhex(nonce), k)
    return body is not None and _APPEND.unpack_from(body) == want


def run(args: argparse.Namespace) -> dict:
    """Run one client of the check.

    Args:
        args: The parsed command line (see ``main``).

    Returns:
        The report: ``pass``, ``bound_s``, ``rounds`` and per other client
        ``lock``, ``rounds``, ``rtt_max_s``, ``rtt_p50_s``, ``append_lag_s``;
        ``error`` when the check could not run.
    """
    bound = 0.1 * args.grace_s
    rounds_max = int(args.seconds * 1000 / args.interval_ms) + 2
    os.makedirs(args.dir, exist_ok=True)
    base = os.path.join(args.dir, args.node)
    # Files of an earlier run may remain: only blocks carrying this run's
    # nonces count, so a stale view never passes as an echo.
    nonce = secrets.token_hex(8)
    rep: dict = {"node": args.node, "pass": False, "peers": {}}
    try:
        # The sizes of a pool's super (2 blocks) and of a preallocated log:
        # some clients cache small files whole. The log first: others look
        # for the super.
        log_fd = fmt.open_file(base + ".log", os.O_RDWR | os.O_CREAT)
        fd = fmt.open_file(base + ".super", os.O_RDWR | os.O_CREAT)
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
    seen: dict[str, list] = {}  # other client -> [its nonce, its round]

    def publish() -> None:
        msg = {"magic": MAGIC.decode(), "nonce": nonce, "k": k, "seen": seen}
        _write_block(fd, 0, _seal_json(msg))

    publish()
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
    if len(held) > args.nodes - 1:
        rep["error"] = "more clients' files than --nodes: %s" % sorted(held)
        return rep
    stats = {p: {"lock": None, "rtt_s": [], "append_lag_s": 0.0} for p in held}
    pending: dict[str, tuple[str, int, float]] = {}
    echo_at: dict[str, float] = {}
    # The window opens when round 1 starts (every client is in its loop),
    # so start skew below --wait-s costs no rounds; after it, this client
    # echoes for a while longer so that later starters finish theirs.
    end = linger_end = None
    deadline = time.monotonic() + args.wait_s
    while True:
        now = time.monotonic()
        if end is None and now > deadline:
            rep["error"] = "the other clients never echoed round 0"
            break
        if linger_end is not None and now > linger_end:
            break
        measuring = end is None or now < end
        for p, (pfd, plog) in held.items():
            beat = _beat(pfd)
            if beat is None:
                continue
            pn, pk = beat["nonce"], beat["k"]
            if seen.get(p, [None])[0] != pn or pk > seen[p][1]:
                seen[p] = [pn, pk]
                if pk > 0 and p not in pending:
                    pending[p] = (pn, pk, now)
            if p in pending:
                pn0, pk0, t0 = pending[p]
                if pn0 != pn:
                    del pending[p]  # the client restarted
                elif _appended(plog, pn0, pk0):
                    del pending[p]
                    if measuring:
                        lag = max(stats[p]["append_lag_s"], now - t0)
                        stats[p]["append_lag_s"] = lag
            if p not in echo_at and beat["seen"].get(args.node) == [nonce, k]:
                echo_at[p] = now
        if measuring and len(echo_at) == len(held) and k < rounds_max:
            if k > 0 and end is not None:
                for p in held:
                    stats[p]["rtt_s"].append(echo_at[p] - sent_at)
            if k == 0:
                end = now + args.seconds
                for p, (pfd, _) in held.items():  # each client holds its lock
                    stats[p]["lock"] = lock_visible(pfd)
            k += 1
            echo_at = {}
            _write_block(
                log_fd, k, fmt.seal(_APPEND.pack(MAGIC, bytes.fromhex(nonce), k))
            )
            sent_at = time.monotonic()
        if end is not None and linger_end is None and (now >= end or k >= rounds_max):
            linger_end = now + max(1.0, 2 * bound)
        publish()
        time.sleep(args.interval_ms / 1000)
    if end is not None:
        for p, (_, _, t0) in pending.items():
            lag = max(stats[p]["append_lag_s"], time.monotonic() - t0)
            stats[p]["append_lag_s"] = lag
    for fds in held.values():
        for f in fds:
            os.close(f)
    os.close(log_fd)
    os.close(fd)
    ok = "error" not in rep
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
    """Command-line entry point: print the JSON report, then PASS or FAIL.

    Args:
        argv: Arguments without the program name; ``sys.argv`` when None.

    Returns:
        The exit status: 0 on PASS, 1 otherwise.
    """
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dir", required=True, help="empty directory on the mount")
    ap.add_argument("--node", required=True, help="unique name of this client")
    ap.add_argument("--nodes", type=int, required=True, help="clients taking part")
    ap.add_argument("--seconds", type=float, default=30.0)
    ap.add_argument("--interval-ms", type=float, default=20.0)
    ap.add_argument("--grace-s", type=float, default=5.0, help="the pools' grace_s")
    ap.add_argument("--wait-s", type=float, default=60.0, help="wait for the others")
    args = ap.parse_args(argv)
    if not 2 <= args.nodes <= MAX_NODES:
        ap.error("--nodes must be 2 to %d" % MAX_NODES)
    if not args.node or len(args.node) > MAX_NAME or "/" in args.node:
        ap.error("--node must be 1 to %d characters, without '/'" % MAX_NAME)
    rep = run(args)
    print(json.dumps(rep))
    print("PASS" if rep["pass"] else "FAIL", file=sys.stderr)
    return 0 if rep["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
