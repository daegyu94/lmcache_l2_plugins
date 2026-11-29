# SPDX-License-Identifier: Apache-2.0
"""The reader side of a posix_dfs namespace: discovery, log tailing, peer reads.

Every server reads every other pool without locks or RPCs. It tails each
peer's manifest log into a per-peer index and validates every object it
reads (``pool.read_object``). Segments are never rewritten, so an index entry
that is old names bytes that are still that object's or gone: no freshness
check is needed. Each peer is refreshed on its own thread, and the pools
directory is listed on another, so a call that blocks on one pool's files (a
partitioned owner's caps or locks, a hung mount) delays only that pool (design
``docs/design/posix_dfs/shared-l2.md`` section 6).
"""

# Future
from __future__ import annotations

# Standard
from typing import Optional
import errno
import logging
import os
import struct
import threading
import time

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.format import Entry, SegId
from lmcache_l2_plugins.posix_dfs.pool import Clock, read_object

logger = logging.getLogger(__name__)

_ENT = struct.Struct("<IQIQQQI")  # segment, offset, length, fmt_fp, crc

PEERS_PER_TICK = 16
MAX_PEERS = 32
# The pools directory is listed on the first tick and every this many after.
DISCOVER_TICKS = 10
REOPEN_ERRNOS = frozenset({errno.ESTALE, errno.ENOENT, errno.EBADF})


class _Table:
    """One peer's index, ``key_hash -> packed entry``, and each segment's keys."""

    def __init__(self) -> None:
        self.index: dict[bytes, bytes] = {}
        self.by_seg: dict[SegId, list[bytes]] = {}

    def apply(self, recs: list[tuple]) -> list[SegId]:
        """Apply log records; returns the segments they drop."""
        dropped = []
        for rec in recs:
            if rec[0] == fmt.REC_PUT:
                e = rec[2]
                self.index[rec[1]] = _ENT.pack(*e.seg, e.off, e.length, e.fmt_fp, e.crc)
                self.by_seg.setdefault(e.seg, []).append(rec[1])
            elif rec[0] == fmt.REC_DEL:
                e = self.get(rec[1])
                if e is not None and (e.seg, e.off) == rec[2:4]:
                    del self.index[rec[1]]
            elif rec[0] == fmt.REC_DROP:
                dropped.append(rec[1])
                for k in self.by_seg.pop(rec[1], []):
                    e = self.get(k)
                    if e is not None and e.seg == rec[1]:
                        del self.index[k]
        return dropped

    def get(self, khash: bytes) -> Optional[Entry]:
        v = self.index.get(khash)
        if v is None:
            return None
        f = _ENT.unpack(v)
        return Entry(f[0:3], *f[3:7])


class _Peer:
    """Refresh state of one peer pool.

    ``lock`` guards ``table`` and ``data_fds``; ``PeerSet._lock`` guards
    ``reads``; the rest is touched only by the peer's refresh thread.
    """

    def __init__(self, root: str, pool_id: str) -> None:
        self.pool_id = pool_id
        self.dir = os.path.join(root, "pools", pool_id)
        self.lock = threading.Lock()
        self.table = _Table()
        self.seq_seen = (0, 0)  # (epoch, seq) of the newest super followed
        self.log_name = ""
        self.log_fd = -1
        self.next_block = 0
        self.super_fd = -1
        self.data_fds: dict[SegId, int] = {}
        self.worker: Optional[threading.Thread] = None
        self.kick = threading.Event()  # set by the tick: refresh once
        self.idle = threading.Event()  # clear while a refresh runs
        self.idle.set()
        self.reads: list[float] = []  # start times of loads in flight
        self.failed: Optional[str] = None
        self.last_error = ""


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
    ) -> None:
        """Start tailing the namespace's pools.

        Args:
            root: Namespace directory.
            own_pool_id: This server's pool, never read as a peer.
            refresh_s: Tick period; each tick polls up to 16 peers.
            clock: Clock source; tests pass a fake.
            start: Start the refresh thread (tests call ``tick`` by hand).
            max_reads: The caller's I/O threads for peer loads. A new read is
                refused while ``max_reads - 1`` reads are in flight on its
                peer, or as many reads older than ``refresh_s`` on all peers
                (at least 1), so reads blocked on one peer's files cannot take
                every thread.
        """
        self.root = root
        self.own = own_pool_id
        self.refresh_s = refresh_s
        self.clock = clock or Clock()
        self._peers: list[_Peer] = []
        self._unindexed: set[str] = set()  # pools beyond MAX_PEERS
        self._cursor = 0
        self._ticks = 0
        self._lock = threading.Lock()
        self._max_reads = max(1, max_reads - 1)
        self._discoverer: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        if start:
            self._thread = threading.Thread(
                target=self._loop, name="posix-dfs-refresh", daemon=True
            )
            self._thread.start()

    def lookup(self, khash: bytes) -> bool:
        """Whether a peer lists ``khash``: a hint, nothing is pinned."""
        for peer in self._snapshot():
            with peer.lock:
                if khash in peer.table.index:
                    return True
        return False

    def read(self, khash: bytes, dst: memoryview, fmt_fp: int) -> Optional[str]:
        """Validated read of a peer object into ``dst``.

        Returns:
            None on success, else the miss reason: ``absent``, ``busy`` (too
            many stuck peer reads), ``errno`` (its segment is gone) or a
            reason of ``read_object``.
        """
        reason = "absent"
        for peer in self._snapshot():
            with peer.lock:
                e = peer.table.get(khash)
            if e is None:
                continue
            t_read = self._enter_read(peer)
            if t_read is None:
                reason = "busy"  # earlier reads are stuck in the filesystem
                continue
            try:
                try:
                    fd = self._data_fd(peer, e.seg)
                except OSError:
                    reason = "errno"  # dropped meanwhile; another peer may have it
                    continue
                reason = read_object(fd, khash, e, dst, fmt_fp)
            finally:
                self._exit_read(peer, t_read)
            if reason is None:
                return None
        return reason

    def tick(self) -> None:
        """Discover new pools, then refresh up to 16 peers round-robin.

        The directory listing and each refresh run on their own threads; the
        tick waits for each at most ``refresh_s`` and skips one whose previous
        run has not returned, so a blocked listing or peer delays the others by
        one ``refresh_s`` at most.
        """
        due = self._ticks % DISCOVER_TICKS == 0
        if due and (self._discoverer is None or not self._discoverer.is_alive()):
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
                    continue  # still blocked: only this peer is late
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
        self._ticks += 1

    def status(self) -> dict:
        """Return reader metrics for ``report_status``."""
        peers = self._snapshot()
        with self._lock:
            not_indexed = len(self._unindexed)
        return {
            "peers": len(peers),
            "peer_entries": sum(len(p.table.index) for p in peers),
            "peers_failed": sorted(p.pool_id for p in peers if p.failed),
            "peers_not_indexed": not_indexed,
            # A peer that stays here is blocked in a syscall on its files.
            "peers_refreshing": sum(1 for p in peers if not p.idle.is_set()),
        }

    def close(self) -> None:
        """Stop refreshing and close every peer fd.

        Does not wait for a refresh or listing that is blocked: its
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
            if self._stop.is_set():
                break
            try:
                self._refresh(peer)
            except Exception as err:
                logger.exception("posix_dfs: refresh of %s failed", peer.pool_id)
                self._fail(peer, repr(err))
            peer.idle.set()
        self._close_peer(peer)

    def _enter_read(self, peer: _Peer) -> Optional[float]:
        """Register a peer read; None if a cap is reached.

        One peer may have at most ``max_reads - 1`` reads in flight, so a
        peer that hangs cannot take every thread before its reads look stuck;
        all peers together at most ``max_reads - 1`` stuck ones.
        """
        now = self.clock.monotonic()

        def stuck(p: _Peer) -> int:
            return sum(now - t > self.refresh_s for t in p.reads)

        with self._lock:
            if (
                len(peer.reads) >= self._max_reads
                or sum(map(stuck, self._peers)) >= self._max_reads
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
        except OSError:
            logger.exception("posix_dfs: cannot list the pools of %s", self.root)

    def _discover(self) -> None:
        """Index new pool directories, the first ``MAX_PEERS`` by name."""
        try:
            ids = sorted(os.listdir(os.path.join(self.root, "pools")))
        except FileNotFoundError:
            return  # no pool was opened in this namespace yet
        with self._lock:
            known = {p.pool_id for p in self._peers}
            for pid in ids:
                if pid == self.own or pid in known or pid in self._unindexed:
                    continue
                if len(self._peers) >= MAX_PEERS:
                    self._unindexed.add(pid)
                    logger.warning(
                        "posix_dfs: more than %d peers; %s is not indexed",
                        MAX_PEERS,
                        pid,
                    )
                    continue
                self._peers.append(_Peer(self.root, pid))
                known.add(pid)

    def _refresh(self, peer: _Peer) -> None:
        try:
            if peer.super_fd < 0:
                path = os.path.join(peer.dir, "super")
                peer.super_fd = fmt.open_file(path, os.O_RDONLY)
            sb = fmt.read_super(peer.super_fd)
            if peer.failed is not None:
                if sb is None or (sb.epoch, sb.seq) <= peer.seq_seen:
                    return
                # The owner wrote a newer super (a restart or a new log): retry.
                logger.info("posix_dfs: reading peer %s again", peer.pool_id)
                peer.failed = None
                peer.log_name = ""
            if sb is None or not sb.log_name or (sb.epoch, sb.seq) < peer.seq_seen:
                # Torn, no log yet, or a late write of an older start: an old
                # log only gets no more records, so keep the current one.
                return
            peer.seq_seen = (sb.epoch, sb.seq)
            if sb.version != fmt.FORMAT_VERSION:
                self._fail(peer, "unknown format version %d" % sb.version)
                return
            if sb.log_name != peer.log_name:
                self._rebuild(peer, sb)
                return
            recs, nxt = fmt.read_log(peer.log_fd, sb, peer.next_block, keys=False)
            with peer.lock:
                gone = peer.table.apply(recs)
                fds = [peer.data_fds.pop(s) for s in gone if s in peer.data_fds]
            for fd in fds:
                os.close(fd)  # an unlinked segment holds space while it is open
            peer.next_block = nxt
            peer.last_error = ""
        except OSError as err:
            if err.errno in REOPEN_ERRNOS:
                self._close_peer(peer)
            if str(err) != peer.last_error:  # a gone pool would log every tick
                peer.last_error = str(err)
                logger.exception("posix_dfs: refresh of %s failed", peer.pool_id)
        except ValueError as err:
            self._fail(peer, str(err))

    def _rebuild(self, peer: _Peer, sb: fmt.Super) -> None:
        """Read a peer's new log from its start into a fresh table, then swap."""
        try:
            fd = fmt.open_file(os.path.join(peer.dir, sb.log_name), os.O_RDONLY)
        except OSError:
            return  # rotated again meanwhile: the next refresh reads the new name
        try:
            recs, nxt = fmt.read_log(fd, sb, 0, keys=False)
        except BaseException:
            os.close(fd)
            raise
        table = _Table()
        table.apply(recs)
        live = {_ENT.unpack(v)[:3] for v in table.index.values()}
        with peer.lock:
            peer.table = table
            stale = [s for s in peer.data_fds if s not in live]
            fds = [peer.data_fds.pop(s) for s in stale]
        for f in fds:
            os.close(f)
        if peer.log_fd >= 0:
            os.close(peer.log_fd)
        peer.log_fd, peer.log_name, peer.next_block = fd, sb.log_name, nxt

    def _data_fd(self, peer: _Peer, seg: SegId) -> int:
        with peer.lock:
            fd = peer.data_fds.get(seg)
        if fd is not None:
            return fd
        # Open outside the lock: lookups take it, and an open can hang on a
        # hard mount.
        new = fmt.open_file(os.path.join(peer.dir, fmt.seg_name(seg)), os.O_RDONLY)
        with peer.lock:
            # Closed, or its DROP was applied while it was opened: keeping
            # the fd would pin an unlinked file.
            gone = self._stop.is_set() or seg not in peer.table.by_seg
            fd = new if gone else peer.data_fds.setdefault(seg, new)
        if gone or fd != new:
            os.close(new)
        if gone:
            raise OSError(errno.EBADF, "peer set is closed or segment dropped")
        return fd

    def _fail(self, peer: _Peer, why: str) -> None:
        if peer.failed is None:
            with peer.lock:
                peer.table = _Table()  # its keys miss from now
            peer.failed = why
            logger.error("posix_dfs: peer %s fails closed: %s", peer.pool_id, why)

    def _close_peer(self, peer: _Peer) -> None:
        """Drop a peer's fds; it is reopened (and its log reread) on demand.

        The files may be another pool's after reopening: a recreated pool
        restarts at epoch 1.
        """
        peer.seq_seen = (0, 0)
        with peer.lock:
            fds, peer.data_fds = list(peer.data_fds.values()), {}
            peer.log_name = ""  # forces a rebuild after reopening
        if peer.log_fd >= 0:
            fds.append(peer.log_fd)
            peer.log_fd = -1
        for fd in fds:
            os.close(fd)
        if peer.super_fd >= 0:
            os.close(peer.super_fd)
            peer.super_fd = -1
