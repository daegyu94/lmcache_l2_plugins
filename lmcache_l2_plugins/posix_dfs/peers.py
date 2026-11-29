# SPDX-License-Identifier: Apache-2.0
"""The reader side of a posix_dfs namespace: registry, log tailing, peer reads.

Every server reads every other pool without locks or RPCs. It tails each
peer's manifest log into a per-peer index and validates each object it reads
(``pool.read_object``). A peer read is accepted only if it finished within
``G - delta`` of the start ``r`` of that peer's last *complete* refresh, so an
extent the owner freed and reused after its grace period is never served; see
``docs/design/posix_dfs/shared-l2.md`` section 5.3. Each peer is refreshed on
its own thread, and the registry is read on another, so a blocked call on one
pool's files or on the registry (a partitioned owner's caps, locks or tokens, a
hung mount) ages and fails closed alone (section 8).
"""

# Future
from __future__ import annotations

# Standard
from typing import Any, Callable, Optional
import errno
import fcntl
import logging
import os
import struct
import threading
import time

# Third Party
import numpy as np

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs import pool as pool_mod
from lmcache_l2_plugins.posix_dfs.format import BLOCK, Entry
from lmcache_l2_plugins.posix_dfs.pool import Clock, acquire_fd, read_object, release_fd

logger = logging.getLogger(__name__)

REG_MAGIC = b"DFSR"
_REG = struct.Struct("<4sH")

PEERS_PER_TICK = 16
MAX_PEERS = 32
# A tail read stops after this many blocks; the refresh then does not count.
MAX_TICK_BLOCKS = 4096
INODE_CHECK_TICKS = 50
# An indexed pool whose super this reader saw unchanged for this long gives
# its slot to a pool seen alive; an owner fences itself after lease_s / 2
# without a heartbeat, so this is hysteresis, not a safety margin (section 8).
DEAD_AFTER_S = 600.0
# A probed pool counts as alive while its last change is this recent (2 default
# leases), or within two probe cycles when many pools wait.
LIVE_WITHIN_S = 180.0
PROBE_EVERY_S = 1.0
REOPEN_ERRNOS = frozenset({errno.ESTALE, errno.ENOENT, errno.EBADF})
# Every this many refreshes of a peer (and on its first), check the contract
# properties one client cannot check alone; locks once per epoch (section 7.1).
CONTRACT_CHECK_TICKS = 50
# struct flock of 64-bit Linux: l_type, l_whence, l_start, l_len, l_pid.
_FLOCK = struct.Struct("@hhqqi4x")

_ROW = np.dtype(
    [
        ("gen", "<u8"),
        ("ns_gen", "<u8"),
        ("length", "<u8"),
        ("fmt_fp", "<u8"),
        ("crc", "<u4"),
        ("file", "u1"),
        ("off", "<u8"),
        ("alloc", "<u8"),
    ]
)


def lock_visible(fd: int) -> bool:
    """Whether another process holds a conflicting fcntl lock on ``fd``'s file.

    ``F_GETLK`` reports locks of other processes, on other clients too when
    the filesystem's fcntl locks are cluster-wide.

    Args:
        fd: An fd of the file, read-only is enough.

    Returns:
        True if ``F_GETLK`` reports a write lock of the whole file as blocked.

    Raises:
        OSError: ``F_GETLK`` failed (for example ENOLCK).
    """
    arg = _FLOCK.pack(fcntl.F_WRLCK, os.SEEK_SET, 0, 0, 0)
    return _FLOCK.unpack(fcntl.fcntl(fd, fcntl.F_GETLK, arg))[0] != fcntl.F_UNLCK


def read_fresh_super(path: str) -> Optional[fmt.Super]:
    """Read a super through a new fd, which the reader then closes.

    Args:
        path: The peer's ``super``; this process must hold no lock on it.

    Returns:
        The newer valid copy, or None if neither copy is valid.

    Raises:
        OSError: The open or the read failed.
    """
    fd = fmt.open_file(path, os.O_RDONLY)
    try:
        return fmt.read_super(fd)
    finally:
        os.close(fd)


def fresh_log_has_block(path: str, epoch: int, block_no: int) -> bool:
    """Whether a new fd on a peer's log reads a valid block ``block_no``.

    Args:
        path: The peer's current log.
        epoch: The epoch in that log's name.
        block_no: The first block the held fd has not seen.

    Raises:
        OSError: The open or the read failed.
    """
    fd = fmt.open_file(path, os.O_RDONLY)
    try:
        buf = fmt.aligned_buffer(BLOCK)
        if os.preadv(fd, [buf], block_no * BLOCK) != BLOCK:
            return False
        try:
            return fmt.parse_block(buf, epoch, block_no, keys=False) is not None
        except ValueError:
            return True  # valid but malformed: the held fd fails the peer on it
    finally:
        os.close(fd)


def _epoch(log_name: str) -> int:
    return int(log_name.split(".")[1])


def _log_id(log_name: str) -> tuple[int, int]:
    epoch, n = log_name.split(".")[1:3]
    return int(epoch), int(n)


def encode_registry(pool_id: str) -> bytes:
    """Return the sealed registry block for ``pool_id``."""
    raw = pool_id.encode()
    return fmt.seal(_REG.pack(REG_MAGIC, len(raw)) + raw)


def decode_registry(block: Any, _block_no: int = 0) -> Optional[str]:
    """Return the pool id in a registry block, or None if it is invalid."""
    body = fmt.unseal(block)
    if body is None:
        return None
    magic, n = _REG.unpack_from(body)
    if magic != REG_MAGIC:
        return None
    return bytes(body[_REG.size : _REG.size + n]).decode()


def register_pool(root: str, pool_id: str) -> None:
    """Add ``pool_id`` to the namespace registry unless it is already there.

    Under an fcntl lock on ``registry``: a torn last block is overwritten,
    otherwise the entry is appended.
    """
    path = os.path.join(root, "registry")
    fd = acquire_fd(path, create=True)
    try:
        fcntl.lockf(fd, fcntl.LOCK_EX)
        try:
            ids, n = read_registry(fd, 0)
            if pool_id in ids:
                return
            buf = fmt.aligned_buffer(BLOCK)
            buf[:] = encode_registry(pool_id)
            fmt.pwrite_full(fd, [buf], n * BLOCK, BLOCK)
            os.fdatasync(fd)
        finally:
            fcntl.lockf(fd, fcntl.LOCK_UN)
    finally:
        release_fd(path)


def read_registry(fd: int, first: int) -> tuple[list[str], int]:
    """Read pool ids from block ``first`` up to the first invalid block.

    Returns:
        ``(pool_ids, next_block)``; a torn last block ends the list and is
        overwritten by the next registration.
    """
    ids, nxt, _ = fmt.read_blocks(fd, first, 1 << 20, decode_registry)
    return ids, nxt


class _Table:
    """One peer's index: ``key_hash -> row`` plus numpy rows of the entries."""

    def __init__(self) -> None:
        self.rows = np.zeros(1024, dtype=_ROW)
        self.index: dict[bytes, int] = {}
        self.free: list[int] = []

    def apply(self, recs: list[fmt.Record]) -> None:
        for rec in recs:
            if isinstance(rec, fmt.PutRecord):
                khash, e = rec.khash, rec.entry
                row = self.index.get(khash)
                if row is None:
                    row = self.free.pop() if self.free else len(self.index)
                    if row >= len(self.rows):
                        self.rows = np.resize(self.rows, 2 * len(self.rows))
                    self.index[khash] = row
                self.rows[row] = (
                    e.gen,
                    e.ns_gen,
                    e.length,
                    e.fmt_fp,
                    e.crc,
                    e.file,
                    e.off,
                    e.alloc,
                )
            elif isinstance(rec, fmt.DelRecord):
                row = self.index.get(rec.khash)
                # Only the DEL of this exact object removes it (I9).
                if row is not None and int(self.rows[row]["gen"]) == rec.gen:
                    del self.index[rec.khash]
                    self.free.append(row)

    def get(self, khash: bytes) -> Optional[Entry]:
        row = self.index.get(khash)
        if row is None:
            return None
        r = self.rows[row]
        return Entry(*(int(r[f]) for f in _ROW.names))


class _Peer:
    """Refresh state of one peer pool.

    ``lock`` guards ``table``, ``r`` and ``data_fds``; ``PeerSet._lock`` guards
    ``reads``; the rest is touched only by the peer's refresh thread.
    """

    def __init__(self, root: str, pool_id: str, now: float) -> None:
        self.pool_id = pool_id
        self.dir = os.path.join(root, "pools", pool_id)
        self.lock = threading.Lock()
        self.table = _Table()
        self.r: Optional[float] = None  # BOOTTIME start of the last full refresh
        self.grace_s = 0.0
        self.epoch_seen = 0
        self.seq_seen = 0
        self.log_name = ""
        self.log_seen = (0, -1)  # highest (epoch, n) of a log name followed
        self.log_fd = -1
        self.next_block = 0
        self.super_fd = -1
        self.data_fds: dict[int, int] = {}
        self.worker: Optional[threading.Thread] = None
        self.kick = threading.Event()  # set by the tick: refresh once
        self.idle = threading.Event()  # clear while a refresh runs
        self.idle.set()
        self.reads: list[float] = []  # start times of loads in flight
        self.failed: Optional[str] = None
        self.warned_grace = False
        self.refreshes = 0
        self.last_error = ""
        self.retired = False  # dropped from the index: no new loads, worker exits
        self.super_seen: Optional[fmt.Super] = None
        # Contract checks (section 7.1): the (epoch, seq) of a live super read
        # while its lock looked free; a newer (epoch, seq) a fresh open saw,
        # with when; a log block a fresh open saw (log name, block, when);
        # the epoch whose lock was seen.
        self.lock_unseen_at: Optional[tuple[int, int]] = None
        self.fresh_ahead: Optional[tuple[tuple[int, int], float]] = None
        self.log_ahead: Optional[tuple[str, int, float]] = None
        self.lock_seen_epoch = 0
        # An epoch whose live lock was not visible: keys miss until a higher one.
        self.lock_unseen_epoch: Optional[int] = None
        self.real_dir: Optional[str] = None  # realpath, resolved once
        self.check_error = ""
        # Monotonic: the read that saw super_seen first, the last completed refresh.
        self.same_since = now
        self.checked_at = now


class _Probe:
    """What super probes saw of a pool that is not indexed."""

    def __init__(self) -> None:
        self.probed = False
        self.sb: Optional[fmt.Super] = None
        # Monotonic: the last probe that saw a change.
        self.changed_at: Optional[float] = None
        # Monotonic: a change seen soon after an earlier one (one zombie's late
        # super write is not a live owner).
        self.alive_at: Optional[float] = None


class PeerSet:
    """Read-only view of every other pool in the namespace.

    Thread safety: ``lookup``, ``read`` and ``status`` may be called from any
    thread. The tick (one thread, or the caller of ``tick``) discovers pools and
    kicks each peer's own refresh thread; only that thread mutates the peer.
    """

    def __init__(
        self,
        root: str,
        own_pool_id: str,
        refresh_s: float,
        clock: Optional[Clock] = None,
        start: bool = True,
        max_reads: int = 4,
        on_violation: Optional[Callable[[str], None]] = None,
    ) -> None:
        """Start tailing the namespace's pools.

        Args:
            root: Namespace directory.
            own_pool_id: This server's pool, never read as a peer.
            refresh_s: Tick period; each tick polls up to 16 peers.
            clock: Clock source; tests pass a fake.
            start: Start the refresh thread (tests call ``tick`` by hand).
            max_reads: The caller's I/O threads. A peer read in flight for
                longer than ``refresh_s`` counts as stuck; a new read is refused
                while ``max_reads // 2`` stuck reads are on its peer or
                ``max_reads - 1`` on all peers (at least 1), so reads blocked
                on one peer's files cannot take every I/O thread.
            on_violation: Called once, from a refresh thread, when an open
                fd on a peer's super does not see a write that a fresh open
                saw within ``0.1 x grace_s``. From then on no peer is read;
                the owner fences its pool through it. A peer whose live lock
                is not visible only fails closed itself.
        """
        self.root = root
        self.own = own_pool_id
        self.refresh_s = refresh_s
        self.clock = clock or Clock()
        self._peers: list[_Peer] = []
        self._reg_next = 0
        self._reg_fd = -1  # held across ticks: no OPEN/CLOSE per tick
        self._cursor = 0
        self._ticks = 0
        self._last_tick_s = 0.0
        self._lock = threading.Lock()
        self._max_reads = max(1, max_reads - 1)
        self._max_peer_reads = max(1, max_reads // 2)
        self._known_n = 0
        self._discoverer: Optional[threading.Thread] = None
        self._unindexed: dict[str, _Probe] = {}  # registered, no slot
        self._probe_cursor = 0
        self._last_probe = float("-inf")
        self._period_s = 0.0
        self._on_violation = on_violation
        self.violation: Optional[str] = None
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        if start:
            self._thread = threading.Thread(
                target=self._loop, name="posix-dfs-refresh", daemon=True
            )
            self._thread.start()

    def lookup(self, khash: bytes) -> bool:
        """Whether a fresh peer lists ``khash``: a hint, nothing is pinned."""
        if self.violation is not None:
            return False
        now = self.clock.boottime()
        for peer in self._snapshot():
            with peer.lock:
                r = peer.r
                hit = khash in peer.table.index
            if hit and r is not None and now - r < 0.9 * peer.grace_s:
                return True
        return False

    def read(self, khash: bytes, dst: memoryview, fmt_fp: int) -> Optional[str]:
        """Validated read of a peer object into ``dst``.

        Returns:
            None on success, else the miss reason: ``absent``, ``stale``
            (the freshness check failed), ``busy`` (too many stuck peer
            reads), ``contract`` (the filesystem broke the contract) or a
            reason of ``read_object``.
        """
        if self.violation is not None:
            return "contract"
        stale = busy = failed = False
        for peer in self._snapshot():
            with peer.lock:  # r first, then the entry (R1)
                r = peer.r
                e = peer.table.get(khash)
                grace = peer.grace_s
            if e is None or peer.retired:
                continue
            if r is None or self.clock.boottime() - r >= 0.9 * grace:
                stale = True  # another peer may hold a fresh copy
                continue
            t_read = self._enter_read(peer)
            if t_read is None:
                busy = True  # earlier reads are stuck in the filesystem
                continue
            try:
                pool_mod.fault("peer.resolved")
                try:
                    fd = self._data_fd(peer, e.file)
                except OSError:
                    failed = True  # another peer may hold a copy
                    continue
                reason = read_object(fd, khash, e, dst, fmt_fp)
            finally:
                self._exit_read(peer, t_read)
            pool_mod.fault("load.after_read")
            if reason is None and self.clock.boottime() - r >= 0.9 * grace:
                return "stale"
            return reason
        if busy or failed:
            return "busy" if busy else "errno"
        return "stale" if stale else "absent"

    def tick(self) -> None:
        """Discover new pools, then refresh up to 16 peers round-robin.

        The registry read and each refresh run on their own threads; the tick
        waits for each at most ``refresh_s`` and skips one whose previous run
        has not returned, so a blocked registry or peer delays the others by
        one ``refresh_s`` at most.
        """
        t0 = time.monotonic()
        if self._discoverer is None or not self._discoverer.is_alive():
            self._discoverer = threading.Thread(
                target=self._discover_logged, name="posix-dfs-discover", daemon=True
            )
            self._discoverer.start()
            self._discoverer.join(self.refresh_s)
        peers = self._snapshot()
        kicked = []
        if peers:
            n = min(len(peers), PEERS_PER_TICK)
            for i in range(n):
                peer = peers[(self._cursor + i) % len(peers)]
                if not peer.idle.is_set():
                    continue  # still blocked: this peer ages and fails closed
                peer.idle.clear()
                if peer.worker is None:
                    peer.worker = threading.Thread(
                        target=self._work,
                        args=(peer,),
                        name="posix-dfs-refresh-%s" % peer.pool_id,
                        daemon=True,  # may sit in a syscall that never returns
                    )
                    peer.worker.start()
                peer.kick.set()
                kicked.append(peer)
            self._cursor = (self._cursor + n) % len(peers)
        deadline = time.monotonic() + self.refresh_s
        for peer in kicked:
            peer.idle.wait(max(0.0, deadline - time.monotonic()))
        self._reclaim()
        self._ticks += 1
        self._last_tick_s = time.monotonic() - t0

    def status(self) -> dict:
        """Return reader metrics for ``report_status``."""
        now = self.clock.boottime()
        now_m = self.clock.monotonic()
        peers = self._snapshot()
        ages = [now - p.r if p.r is not None else None for p in peers]
        known = [a for a in ages if a is not None]
        with self._lock:
            live = self._live_within()
            waiting = sum(
                p.alive_at is not None and now_m - p.alive_at < live
                for p in self._unindexed.values()
            )
        return {
            "peers": len(peers),
            "oldest_refresh_age_s": max(known) if known else None,
            "peer_entries": sum(len(p.table.index) for p in peers),
            "peers_failed": sorted(
                p.pool_id for p in peers if p.failed or p.lock_unseen_epoch is not None
            ),
            "peers_not_indexed": len(self._unindexed),
            # Not indexed although seen alive: waiting for a dead peer's slot.
            "peers_not_indexed_live": waiting,
            # A peer that stays here is blocked in a syscall on its files.
            "peers_refreshing": sum(1 for p in peers if not p.idle.is_set()),
            "contract_violation": self.violation,
        }

    def close(self) -> None:
        """Stop refreshing and close every peer fd.

        Does not wait for a refresh or registry read that is blocked: its
        thread closes the fds when the syscall returns.
        """
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        for peer in self._snapshot():
            if peer.worker is None:
                self._close_peer(peer)
                continue
            idle = peer.idle.is_set()
            peer.kick.set()  # the worker sees _stop, closes the peer and exits
            if idle:
                peer.worker.join()
        if self._discoverer is not None:
            self._discoverer.join(self.refresh_s)
            if self._discoverer.is_alive():
                return  # blocked: the discoverer releases the registry
        self._release_registry()

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _loop(self) -> None:
        while not self._stop.wait(self.refresh_s):
            try:
                self.tick()
            except Exception:
                logger.exception("posix_dfs: refresh tick failed")

    def _work(self, peer: _Peer) -> None:
        """One peer's refresh thread: one refresh per kick until close."""
        while True:
            peer.kick.wait()
            peer.kick.clear()
            if self._stop.is_set() or peer.retired:
                break
            t = self.clock.monotonic()
            try:
                self._refresh(peer)
            except Exception as err:
                logger.exception("posix_dfs: refresh of %s failed", peer.pool_id)
                self._fail(peer, repr(err))
            peer.checked_at = t
            peer.idle.set()
        self._close_peer(peer)

    def _enter_read(self, peer: _Peer) -> Optional[float]:
        """Register a peer read; None if the stuck-read caps are reached."""
        now = self.clock.monotonic()

        def stuck(p: _Peer) -> int:
            return sum(now - t > self.refresh_s for t in p.reads)

        with self._lock:
            if (
                peer.retired
                or sum(map(stuck, self._peers)) >= self._max_reads
                or stuck(peer) >= self._max_peer_reads
            ):
                return None
            peer.reads.append(now)
            return now

    def _exit_read(self, peer: _Peer, t_read: float) -> None:
        with self._lock:
            peer.reads.remove(t_read)

    def _snapshot(self) -> list[_Peer]:
        with self._lock:
            return list(self._peers)

    def _discover_logged(self) -> None:
        try:
            self._discover()
        except Exception:
            logger.exception("posix_dfs: registry read failed")
        if self._stop.is_set():
            self._release_registry()

    def _release_registry(self) -> None:
        if self._reg_fd >= 0:
            self._reg_fd = -1
            release_fd(os.path.join(self.root, "registry"))

    def _discover(self) -> None:
        path = os.path.join(self.root, "registry")
        if self._reg_fd < 0:
            if not os.path.exists(path):
                return
            self._reg_fd = acquire_fd(path, write=False)
        try:
            # fstat refreshes the cached size: FUSE clips O_DIRECT reads at it.
            ino = os.fstat(self._reg_fd).st_ino
            if self._ticks % INODE_CHECK_TICKS == 0 and ino != os.stat(path).st_ino:
                raise OSError(errno.ESTALE, "registry was replaced")
            ids, self._reg_next = read_registry(self._reg_fd, self._reg_next)
        except OSError as err:
            if err.errno in REOPEN_ERRNOS:
                self._reg_fd, self._reg_next = -1, 0
                release_fd(path)
            raise
        now = self.clock.monotonic()
        with self._lock:
            known = {p.pool_id for p in self._peers}
            for pid in ids:
                if pid == self.own or pid in known or pid in self._unindexed:
                    continue
                if len(self._peers) >= MAX_PEERS:
                    self._unindexed[pid] = _Probe()
                    logger.warning(
                        "posix_dfs: more than %d peers; %s is not indexed",
                        MAX_PEERS,
                        pid,
                    )
                    continue
                self._peers.append(_Peer(self.root, pid, now))
                known.add(pid)
            n = len(self._peers)
            waiting = list(self._unindexed)
            # Never-probed ids first, so a new or returning pool is not queued
            # behind every dead one.
            fresh = next(
                (pid for pid, p in self._unindexed.items() if not p.probed), None
            )
        if n != self._known_n:
            self._known_n = n
            self._period_s = -(-n // PEERS_PER_TICK) * self.refresh_s
            logger.info("posix_dfs: %d peers, peer period %.3f s", n, self._period_s)
        if waiting and now - self._last_probe >= PROBE_EVERY_S:
            self._last_probe = now
            if fresh is None:
                self._probe_cursor = (self._probe_cursor + 1) % len(waiting)
                fresh = waiting[self._probe_cursor]
            self._probe(fresh)

    def _probe(self, pid: str) -> None:
        """Read an unindexed pool's ``super`` and note whether it changed."""
        path = os.path.join(self.root, "pools", pid, "super")
        sb = None
        try:
            fd = acquire_fd(path, write=False)
            try:
                sb = fmt.read_super(fd)
            finally:
                release_fd(path)
        except OSError:
            pass  # a gone pool: no change
        now = self.clock.monotonic()
        live = self._live_within()
        with self._lock:
            p = self._unindexed.get(pid)
            if p is None:
                return  # indexed meanwhile
            if sb is not None and sb != p.sb:
                if p.probed:
                    if p.changed_at is not None and now - p.changed_at < live:
                        p.alive_at = now
                    p.changed_at = now
                p.sb = sb
            p.probed = True

    def _reclaim(self) -> None:
        """Give dead peers' slots to unindexed pools seen alive (section 8).

        Runs at the end of the tick, after its kicks: the tick thread is the
        only one that starts refreshes, so an idle peer stays idle here. A
        dead peer still serves its objects, so the one unchanged longest goes
        first, and only to a pool that is waiting.
        """
        now = self.clock.monotonic()
        live = self._live_within()
        dropped = []
        with self._lock:
            for pid, p in list(self._unindexed.items()):
                if p.alive_at is None or now - p.alive_at >= live:
                    continue
                dead = [
                    (q.same_since, i)
                    for i, q in enumerate(self._peers)
                    if q.checked_at - q.same_since >= DEAD_AFTER_S
                    and q.idle.is_set()
                    and not q.reads
                ]
                if not dead:
                    break
                i = min(dead)[1]
                old = self._peers[i]
                old.retired = True
                if old.worker is not None:
                    old.kick.set()  # the worker sees retired, closes the peer, exits
                self._peers[i] = _Peer(self.root, pid, now)
                del self._unindexed[pid]
                self._unindexed[old.pool_id] = _Probe()
                dropped.append(old)
        for old in dropped:
            logger.info(
                "posix_dfs: peer %s unchanged for %.0f s; its slot goes to a live pool",
                old.pool_id,
                old.checked_at - old.same_since,
            )
            if old.worker is None:
                self._close_peer(old)

    def _live_within(self) -> float:
        cycle = len(self._unindexed) * max(PROBE_EVERY_S, self.refresh_s)
        return max(LIVE_WITHIN_S, 2 * cycle)

    def _refresh(self, peer: _Peer) -> None:
        if peer.failed or self.violation is not None:
            return
        t_start = self.clock.boottime()  # before the super read
        try:
            if peer.super_fd < 0:
                peer.super_fd = acquire_fd(os.path.join(peer.dir, "super"), write=False)
            peer.refreshes += 1
            if peer.refreshes % INODE_CHECK_TICKS == 0 and peer.log_fd >= 0:
                path = os.path.join(peer.dir, "super")
                if os.fstat(peer.super_fd).st_ino != os.stat(path).st_ino:
                    raise OSError(errno.ESTALE, "super was replaced")
            sb = fmt.read_super(peer.super_fd)
            if sb is not None and sb != peer.super_seen:
                peer.super_seen, peer.same_since = sb, self.clock.monotonic()
            if (
                sb is None
                or (sb.epoch, sb.seq) < (peer.epoch_seen, peer.seq_seen)
                or not sb.log_name
            ):
                # Torn, a zombie's late write over the newest copy (an older
                # epoch or seq: its log name may be stale), or no log yet.
                return  # keep r: the peer ages and fails closed

            if sb.version != fmt.FORMAT_VERSION:
                self._fail(peer, "unknown format version %d" % sb.version)
                return
            peer.epoch_seen, peer.seq_seen = sb.epoch, sb.seq
            # Adopted with r only: a G read now must not stretch an older r.
            grace = sb.grace_ms / 1000
            if not self._check_contract(peer, sb, t_start):
                return
            need = 2 * (self._period_s + self._last_tick_s)
            if grace < need and not peer.warned_grace:
                peer.warned_grace = True
                logger.warning(
                    "posix_dfs: peer %s has grace_s %.3f s but this reader needs "
                    ">= %.3f s; its hits will often fail closed",
                    peer.pool_id,
                    grace,
                    need,
                )
            log_id = _log_id(sb.log_name)
            if log_id < peer.log_seen:
                # Names only grow (§3): a name that goes back or repeats after a
                # newer one is not followed, so r ages and the peer fails closed.
                return
            peer.log_seen = log_id
            if sb.log_name != peer.log_name:
                self._rebuild(peer, sb.log_name, t_start, grace)
                return
            recs, nxt, end = fmt.read_log(
                peer.log_fd,
                _epoch(peer.log_name),
                peer.next_block,
                MAX_TICK_BLOCKS,
                keys=False,
            )
            with peer.lock:
                peer.table.apply(recs)
                if end:  # r advances only when the tail was reached (R2)
                    peer.r, peer.grace_s = t_start, grace
            peer.next_block = nxt
            peer.last_error = ""
            if peer.log_ahead is not None:
                name, block, t_fresh = peer.log_ahead
                if name != peer.log_name or nxt > block:
                    peer.log_ahead = None
                elif t_start - t_fresh > 0.1 * grace:
                    self._violate(
                        "an open fd on the log of %s does not see block %d a "
                        "fresh open saw %.3f s earlier"
                        % (peer.pool_id, block, t_start - t_fresh)
                    )
        except OSError as err:
            if err.errno in REOPEN_ERRNOS:
                self._close_peer(peer)
            if str(err) != peer.last_error:  # a gone pool would log every tick
                peer.last_error = str(err)
                logger.exception("posix_dfs: refresh of %s failed", peer.pool_id)
        except ValueError as err:
            self._fail(peer, str(err))

    def _rebuild(
        self, peer: _Peer, log_name: str, t_start: float, grace: float
    ) -> None:
        """Read a peer's new log from its start into a fresh table, then swap."""
        try:
            fd = fmt.open_file(os.path.join(peer.dir, log_name), os.O_RDONLY)
        except OSError:
            logger.exception(
                "posix_dfs: cannot open log %s of %s", log_name, peer.pool_id
            )
            return
        try:
            table = _Table()
            epoch = _epoch(log_name)
            block = 0
            while True:
                recs, block, end = fmt.read_log(
                    fd, epoch, block, MAX_TICK_BLOCKS, keys=False
                )
                table.apply(recs)
                if end:
                    break
        except Exception as err:
            os.close(fd)
            logger.exception("posix_dfs: rebuild of %s failed", peer.pool_id)
            if not isinstance(err, OSError):
                self._fail(peer, repr(err))
            return
        old = peer.log_fd
        with peer.lock:
            peer.table = table
            peer.r, peer.grace_s = t_start, grace
        peer.log_fd, peer.log_name, peer.next_block = fd, log_name, block
        if old >= 0:
            os.close(old)

    def _data_fd(self, peer: _Peer, file: int) -> int:
        with peer.lock:
            fd = peer.data_fds.get(file)
        if fd is not None:
            return fd
        # Open outside the lock: lookups take it, and an open can hang on a
        # hard mount.
        path = os.path.join(peer.dir, "data.%d" % file)
        new = fmt.open_file(path, os.O_RDONLY)
        with peer.lock:
            # close() sets _stop before it drops this peer's fds under the lock.
            closed = self._stop.is_set()
            fd = new if closed else peer.data_fds.setdefault(file, new)
        if closed or fd != new:
            os.close(new)
        if closed:
            raise OSError(errno.EBADF, "peer set is closed")
        return fd

    def _check_contract(self, peer: _Peer, sb: fmt.Super, t_start: float) -> bool:
        """Check the two contract properties against a live peer (section 7.1).

        Locks, once per epoch of the peer: the owner holds its super's fcntl
        lock from open to close, so a super write of the same epoch after
        ``F_GETLK`` saw the lock free means this client cannot see the
        owner's lock; that pool's keys miss until it starts a higher epoch.
        Visibility: a super, or the log block after the held fd's tail, that
        a fresh open saw must reach the held fd by the first refresh that
        starts ``0.1 x grace_s`` later; if not, this client's own reads are
        stale, so no peer is read any more and ``on_violation`` fences the
        owner.

        Returns:
            Whether the refresh may go on (False: the peer is not trusted).
        """
        at = (sb.epoch, sb.seq)
        if peer.lock_unseen_epoch is not None:
            if sb.epoch <= peer.lock_unseen_epoch:
                return False
            peer.lock_unseen_epoch = None
            logger.info("posix_dfs: peer %s restarted; reading it again", peer.pool_id)
        if peer.lock_unseen_at is not None:
            if sb.clean_close or sb.epoch != peer.lock_unseen_at[0]:
                peer.lock_unseen_at = None
            elif at > peer.lock_unseen_at:
                # Either side's mount may be at fault: this reader only stops
                # trusting that pool (a second owner could write it).
                peer.lock_unseen_at = None
                peer.lock_unseen_epoch = sb.epoch
                with peer.lock:
                    peer.r = None
                logger.error(
                    "posix_dfs: the fcntl lock of live pool %s is not visible "
                    "from this client; its keys miss until it restarts",
                    peer.pool_id,
                )
                return False
        if peer.fresh_ahead is not None:
            ahead, t_fresh = peer.fresh_ahead
            if at >= ahead:
                peer.fresh_ahead = None
            elif t_start - t_fresh > 0.1 * sb.grace_ms / 1000:
                self._violate(
                    "an open fd on the super of %s does not see a write a "
                    "fresh open saw %.3f s earlier" % (peer.pool_id, t_start - t_fresh)
                )
                return False
        if peer.refreshes % CONTRACT_CHECK_TICKS != 1:
            return True
        if peer.real_dir is None:
            peer.real_dir = os.path.realpath(peer.dir)
        if pool_mod.owned_in_process(peer.real_dir):
            return True
        if (
            not sb.clean_close
            and peer.lock_unseen_at is None
            and peer.lock_seen_epoch != sb.epoch
        ):
            try:
                if lock_visible(peer.super_fd):
                    peer.lock_seen_epoch = sb.epoch
                else:
                    peer.lock_unseen_at = at
            except OSError as err:
                self._check_failed(peer, "F_GETLK", err)
        if peer.fresh_ahead is None:
            try:
                fresh = read_fresh_super(os.path.join(peer.dir, "super"))
            except OSError as err:
                self._check_failed(peer, "fresh super read", err)
            else:
                if fresh is not None and (fresh.epoch, fresh.seq) > at:
                    peer.fresh_ahead = ((fresh.epoch, fresh.seq), self.clock.boottime())
        if peer.log_ahead is None and peer.log_name == sb.log_name:
            # Before this refresh's held-fd read, which then usually catches up.
            name, block = peer.log_name, peer.next_block
            try:
                path = os.path.join(peer.dir, name)
                if fresh_log_has_block(path, _epoch(name), block):
                    peer.log_ahead = (name, block, self.clock.boottime())
            except OSError as err:
                self._check_failed(peer, "fresh log read", err)
        return True

    def _check_failed(self, peer: _Peer, what: str, err: OSError) -> None:
        msg = "%s: %s" % (what, err)
        if msg != peer.check_error:  # an unsupported call would log every check
            peer.check_error = msg
            logger.warning(
                "posix_dfs: contract check of %s skipped (%s)", peer.pool_id, msg
            )

    def _violate(self, why: str) -> None:
        with self._lock:
            if self.violation is not None:
                return
            self.violation = why
        logger.error(
            "posix_dfs: this client breaks the posix_dfs visibility contract "
            "(%s); peers are no longer read and this server stops storing",
            why,
        )
        if self._on_violation is not None:
            self._on_violation("filesystem contract: %s" % why)

    def _fail(self, peer: _Peer, why: str) -> None:
        if peer.failed is None:
            with peer.lock:
                peer.r = None  # its keys miss from now, not once r ages
            peer.failed = why
            logger.error("posix_dfs: peer %s fails closed: %s", peer.pool_id, why)

    def _close_peer(self, peer: _Peer) -> None:
        """Drop a peer's fds; its entries go stale until it is reopened.

        The files may be another pool's after reopening: a recreated pool
        restarts at epoch 1 and seq 0 and may reuse log names.
        """
        peer.epoch_seen = peer.seq_seen = 0
        peer.log_seen = (0, -1)
        peer.fresh_ahead = peer.log_ahead = None
        with peer.lock:
            fds, peer.data_fds = list(peer.data_fds.values()), {}
            peer.log_name = ""  # forces a rebuild after reopening
        if peer.log_fd >= 0:
            fds.append(peer.log_fd)
            peer.log_fd = -1
        for fd in fds:
            os.close(fd)
        if peer.super_fd >= 0:
            peer.super_fd = -1
            release_fd(os.path.join(peer.dir, "super"))
