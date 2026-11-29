# SPDX-License-Identifier: Apache-2.0
"""The owner side of a posix_dfs pool: allocation, writes, log, recovery, fencing.

One LMCache server owns one pool and is its only writer. An object is written
once into one extent of one slab, and its PUT record is appended to the
manifest log only after the data write has returned; a DEL is appended before
the extent enters the quarantine, and only after the grace period ``G`` does
the extent go back to the allocator. Readers (``peers.py``) depend on exactly
that order. Data writes are never synced and every PUT and DEL append is:
data that a power loss or a late writeback leaves behind fails validation on
load (design ``docs/design/posix_dfs/shared-l2.md`` §4.1).

The space allocator is ``extent_allocator.py``, copied from
``lmcache/v1/distributed/l2_adapters/raw_block/extent_allocator.py`` at LMCache
PR #6955 head 9def7126e. The plugin owns this copy; a test pins its sha256 as
provenance.
"""

# Future
from __future__ import annotations

# Standard
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Optional
import errno
import fcntl
import heapq
import logging
import mmap
import os
import re
import secrets
import threading
import time

# Third Party
import numpy as np

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.extent_allocator import ExtentAllocator
from lmcache_l2_plugins.posix_dfs.format import (
    BLOCK,
    Entry,
    PoolBusyError,
    PoolCorruptError,
    PoolMismatchError,
    Super,
)

logger = logging.getLogger(__name__)

LOG_NAME = re.compile(r"log\.(\d+)\.(\d+)")
# A log is preallocated (written) to this many blocks, or 8x the live set.
LOG_BLOCKS = 16384
LOG_FILL_CHUNK = 4 << 20
# Rotate when the log exceeds max(MIN_ROTATE_BLOCKS, 4 x live blocks) ...
MIN_ROTATE_BLOCKS = 1024
# ... or is older than this, which bounds cold replay of a long-lived log.
ROTATE_AGE_S = 3600.0
# After a failed online rotation (e.g. a full filesystem), commits and deletes
# do not retry it for this long; a log that fills meanwhile still rotates.
ROTATE_RETRY_S = 60.0
# Errnos after which the owner can no longer trust its lock or its files.
FENCE_ERRNOS = frozenset({errno.EIO, errno.EBADF, errno.ESTALE, errno.ENOLCK})

# Test-only seam, never set in production: called with a crash-point name at
# each ordering step. Tests set it (in a subprocess) to kill the process or
# delay it at that point.
fault_hook: Optional[Callable[[str], None]] = None


@dataclass
class _FdSlot:
    """The process-wide fd of one path and its references."""

    fd: int
    refs: int
    writable: bool
    # Read-only fds replaced by a read-write one, closed with the last release.
    retired: list[int] = field(default_factory=list)


# fcntl locks belong to the process and are dropped when *any* fd on the file
# closes, so every lock-relevant file is opened once per process.
_fd_lock = threading.Lock()
_fd_table: dict[str, _FdSlot] = {}
# Opens and last closes run under a per-path lock, never under _fd_lock: an
# open or close that hangs on one file must not block every other file. A
# second fd must never be opened and closed instead, as that drops the locks.
_path_locks: dict[str, threading.Lock] = {}
_owned: set[str] = set()


# fcntl locks are not supported on this mount (for example a FUSE daemon
# without lock support).
_NO_LOCK_ERRNOS = frozenset({errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOLCK})


def owned_in_process(pool_dir: str) -> bool:
    """Whether an OwnerPool of this process holds ``pool_dir``.

    A process sees none of its own fcntl locks as conflicting, and closing any
    fd of a file drops its locks, so readers must not probe such a pool.
    """
    real = os.path.realpath(pool_dir)  # outside the lock: may block on a DFS
    with _fd_lock:
        return real in _owned


class PoolFencedError(RuntimeError):
    """The owner stopped writing: superseded, lease stale or I/O error."""


class Clock:
    """Clocks of the pool: monotonic for quarantine, BOOTTIME for leases.

    ``CLOCK_BOOTTIME`` keeps running during suspend, so a resumed owner sees
    its lease as stale instead of fresh. Tests pass a fake.
    """

    def monotonic(self) -> float:
        """Return the monotonic clock in seconds."""
        return time.monotonic()

    def boottime(self) -> float:
        """Return CLOCK_BOOTTIME in seconds."""
        return time.clock_gettime(time.CLOCK_BOOTTIME)


def fault(point: str) -> None:
    """Call ``fault_hook`` at a named crash point, if a test set one (test-only)."""
    if fault_hook is not None:
        fault_hook(point)


def acquire_fd(path: str, create: bool = False, write: bool = True) -> int:
    """Return the process-wide fd for ``path``, opening it on first use.

    Args:
        path: File to open (with O_DIRECT).
        create: Create the file if it is missing (only with ``write``).
        write: Open read-write. A reader passes False: on a DFS that grants
            per-client capabilities, a write-open file the client never writes
            still holds write caps, and another client's ``stat`` then waits
            for this client to return them, which a partitioned client never
            does. A read-only acquire reuses a read-write fd if the process
            already has one.

    Returns:
        The fd; read-write if ``write``.
    """
    key = os.path.realpath(path)
    with _path_lock(key):
        with _fd_lock:
            slot = _fd_table.get(key)
            if slot is not None and (slot.writable or not write):
                slot.refs += 1
                return slot.fd
        flags = (os.O_RDWR if write else os.O_RDONLY) | (os.O_CREAT if create else 0)
        fd = fmt.open_file(path, flags)
        with _fd_lock:
            if slot is None:
                _fd_table[key] = _FdSlot(fd, 1, write)
            else:
                # Upgrade: the read-only fd stays open until the last release,
                # as its holders still use it and closing it drops the locks.
                slot.retired.append(slot.fd)
                slot.fd, slot.writable = fd, True
                slot.refs += 1
        return fd


def release_fd(path: str) -> None:
    """Drop one reference; the last one closes the fd (and its locks)."""
    key = os.path.realpath(path)
    with _path_lock(key):
        with _fd_lock:
            slot = _fd_table[key]
            slot.refs -= 1
            if slot.refs:
                return
            del _fd_table[key]
        for fd in [slot.fd, *slot.retired]:
            os.close(fd)


def _path_lock(key: str) -> threading.Lock:
    with _fd_lock:
        return _path_locks.setdefault(key, threading.Lock())


_tls = threading.local()
_ZERO_BLOCK = memoryview(bytes(BLOCK))


def _block_buffers() -> tuple[mmap.mmap, mmap.mmap]:
    """This thread's two reusable 4 KiB O_DIRECT buffers: header, last block."""
    bufs = getattr(_tls, "blocks", None)
    if bufs is None:
        # A fresh mmap per object cost about 6 % of CPU in 4 MiB stores.
        bufs = _tls.blocks = (fmt.aligned_buffer(BLOCK), fmt.aligned_buffer(BLOCK))
    return bufs


def _aligned(view: memoryview) -> bool:
    if view.nbytes == 0:
        return True
    return np.frombuffer(view, dtype=np.uint8).ctypes.data % BLOCK == 0


def object_bytes(length: int) -> int:
    """Bytes one I/O moves for an object: header plus payload in whole blocks."""
    return BLOCK + fmt.round_up(length, BLOCK)


def write_object(fd: int, khash: bytes, e: Entry, src: memoryview) -> bool:
    """Write header and payload of ``e`` with one ``pwritev``.

    Only the last partial block goes through a bounce buffer, unless ``src``
    itself is unaligned for O_DIRECT (no L1 descriptor), when the whole payload
    is bounced.

    Returns:
        True when the payload had to be bounced whole.
    """
    hdr, pad = _block_buffers()
    hdr[:] = fmt.encode_header(khash, e)
    prefix = e.length // BLOCK * BLOCK
    tail = e.length - prefix
    bounced = not _aligned(src)
    if bounced:
        body = fmt.aligned_buffer(fmt.round_up(e.length, BLOCK))
        body[: e.length] = src
        iov: list[Any] = [hdr, body]
    else:
        iov = [hdr] + ([src[:prefix]] if prefix else [])
        if tail:
            pad[:tail] = src[prefix:]
            pad[tail:] = _ZERO_BLOCK[tail:]
            iov.append(pad)
    fmt.pwrite_full(fd, iov, e.off, object_bytes(e.length))
    return bounced


def read_object(
    fd: int, khash: bytes, e: Entry, dst: memoryview, fmt_fp: int
) -> Optional[str]:
    """Read and validate one object into ``dst``.

    Accepts only an exact-length read whose header equals ``e`` field by field
    and whose seeded payload CRC matches; ``dst`` must be exactly ``e.length``
    bytes with fingerprint ``fmt_fp``. Bytes outside ``dst`` are never
    written; on a miss ``dst`` may hold garbage.

    Returns:
        None on success, else the miss reason: ``length`` or ``fmt`` (the
        destination does not match), ``short``, ``header``, ``format``,
        ``generation``, ``crc``, ``einval`` or ``errno``.
    """
    if dst.nbytes != e.length:
        return "length"
    if fmt_fp != e.fmt_fp:
        return "fmt"
    prefix = e.length // BLOCK * BLOCK
    tail = e.length - prefix
    hdr, bounce = _block_buffers()
    whole = None
    if not _aligned(dst):
        whole = fmt.aligned_buffer(fmt.round_up(e.length, BLOCK))
        iov: list[Any] = [hdr, whole]
    else:
        iov = [hdr] + ([dst[:prefix]] if prefix else []) + ([bounce] if tail else [])
    try:
        n = os.preadv(fd, iov, e.off)
    except OSError as err:
        return "einval" if err.errno == errno.EINVAL else "errno"
    if n != object_bytes(e.length):
        return "short"
    reason = fmt.header_matches(hdr, khash, e)
    if reason is not None:
        return reason
    if whole is not None:
        body = memoryview(whole)[: e.length]
        if fmt.crc32(body, fmt.payload_seed(e.gen, khash)) != e.crc:
            return "crc"
        dst[:] = body
        return None
    crc = fmt.crc32(dst[:prefix], fmt.payload_seed(e.gen, khash))
    crc = fmt.crc32(memoryview(bounce)[:tail], crc)
    if crc != e.crc:
        return "crc"
    if tail:
        dst[prefix:] = memoryview(bounce)[:tail]
    return None


def _log_epoch(name: str) -> int:
    return _log_id_of(name)[0]


def _log_id_of(name: str) -> tuple[int, int]:
    m = LOG_NAME.fullmatch(name)
    if m is None:
        raise PoolCorruptError("bad log name %r" % name)
    return int(m.group(1)), int(m.group(2))


class _Batch:
    """The written objects of one ``store`` call, waiting for the group append."""

    __slots__ = ("written", "done", "published")

    def __init__(self, written: list[tuple[int, bytes, str, Entry]]) -> None:
        self.written = written
        self.done = False  # set under _log_lock by the thread that committed it
        self.published = False


class OwnerPool:
    """The single writer of one pool.

    Thread safety: every public method may be called from any thread.
    ``_lock`` guards the index, pins, allocators and quarantine; ``_log_lock``
    serialises log appends, super writes and rotation, and is always taken
    before ``_lock``; ``_pending_lock`` guards only the store batches waiting
    for the next append and is never held with another lock taken inside.
    """

    def __init__(
        self,
        root: str,
        pool_id: str,
        capacity_bytes: int,
        slab_bytes: int,
        nfiles: int,
        align_bytes: int,
        grace_s: float,
        lease_s: float,
        clock: Optional[Clock] = None,
        heartbeat: bool = True,
    ) -> None:
        """Open (or create) the pool, recover it and start the heartbeat.

        Args:
            root: Namespace directory on the shared filesystem.
            pool_id: This owner's pool name inside ``root``.
            capacity_bytes: Pool capacity; rounded down to whole slabs.
            slab_bytes: Slab size; a multiple of ``align_bytes``.
            nfiles: Number of data files the slabs are spread over.
            align_bytes: Extent alignment; a multiple of 4 KiB.
            grace_s: Quarantine before a freed extent is reused (G).
            lease_s: Owner lease; batches stop at lease/2 without a heartbeat,
                and an unclean takeover waits ``takeover_wait_s()`` (about
                lease/2) before it replays. ``lease_s / 60`` must be below
                ``0.9 * grace_s``.
            clock: Clock source; tests pass a fake.
            heartbeat: Start the heartbeat thread (tests drive it by hand).

        Raises:
            ValueError: The geometry is invalid, or ``lease_s / 60`` is not
                below ``0.9 * grace_s``.
            MountRefusedError: The filesystem has no O_DIRECT or no fcntl locks.
            PoolBusyError: Another owner holds the pool.
            PoolMismatchError: The pool on disk has another geometry.
            PoolCorruptError: The directory is not empty but has no valid
                superblock.
            OSError: The filesystem refused O_DIRECT or an I/O failed.
        """
        if align_bytes % BLOCK or slab_bytes % align_bytes or nfiles < 1:
            raise ValueError("align_bytes, slab_bytes or nfiles is invalid")
        # Commits re-read super at most every lease_s / 60, so a superseded
        # owner publishes no PUT more than lease_s / 60 after the epoch bump
        # became visible to it; below 0.9 G that bound stays inside the
        # freshness window (design §5.3). Insurance, not part of the proof:
        # refused rather than warned, so no pool runs with a bound it misses.
        if lease_s / 60 >= 0.9 * grace_s:
            raise ValueError(
                "lease_s / 60 (%.3f s) must be below 0.9 x grace_s (%.3f s): "
                "lower lease_s or raise grace_s" % (lease_s / 60, 0.9 * grace_s)
            )
        self.nslabs = capacity_bytes // slab_bytes
        if self.nslabs < 1:
            raise ValueError("capacity must hold at least one slab")
        self.root = root
        self.pool_id = pool_id
        self.dir = os.path.join(root, "pools", pool_id)
        self.slab_bytes = slab_bytes
        self.nfiles = nfiles
        self.align = align_bytes
        self.max_object_bytes = slab_bytes // 4
        self.grace_s = grace_s
        self.lease_s = lease_s
        # Store commits re-read super at most this often (design §4 step 4).
        self.super_recheck_s = lease_s / 60
        self.capacity_bytes = self.nslabs * slab_bytes
        self.clock = clock or Clock()

        self._lock = threading.Lock()
        self._log_lock = threading.Lock()
        # Store batches whose data writes returned, waiting for the next append.
        self._pending_lock = threading.Lock()
        self._pending: list[_Batch] = []
        self._index: dict[bytes, tuple[Entry, str, int]] = {}
        self._live_rec_bytes = 0
        self._pins: dict[bytes, int] = {}
        self._inflight: dict[bytes, Entry] = {}
        self._quarantine: list[tuple[float, int, int, int]] = []
        self.quarantined_bytes = 0
        self.counters = {
            "alloc_fail_quarantine": 0,
            "alloc_fail_other": 0,
            "store_errors": 0,
            "einval_errors": 0,
            "bounced_objects": 0,
            "rotations": 0,
        }
        self._unlinks: list[tuple[float, str]] = []
        self._ctr = 0
        self._rr = 0
        self.fenced: Optional[str] = None
        self._closed = False
        # close() sets _closing to refuse new stores, then waits on
        # _stores_idle for the _stores still running to finish.
        self._closing = False
        self._stores = 0
        self._stores_idle = threading.Condition(self._lock)
        self._data_fds: list[int] = []
        self._log_fd = -1
        self._super_fd = -1
        # True during an unclean takeover's wait: nothing is indexed or written.
        self.recovering = False
        # Called (heartbeat thread) when a deferred recovery has indexed the pool.
        self.on_recovered: Optional[Callable[[], None]] = None
        # BOOTTIME start of the last super check that passed (see _commit).
        self._super_ok_at = float("-inf")
        # Monotonic time before which _maybe_rotate does not retry a failure.
        self._rotate_retry_at = float("-inf")

        os.makedirs(self.dir, exist_ok=True)
        real = os.path.realpath(self.dir)
        with _fd_lock:
            if real in _owned:
                raise PoolBusyError("pool %s is already open in this process" % real)
            _owned.add(real)
        try:
            self._open()
        except BaseException:
            self._release()
            raise
        self._stop = threading.Event()
        self._hb_thread: Optional[threading.Thread] = None
        if heartbeat:
            self._hb_thread = threading.Thread(
                target=self._heartbeat_loop, name="posix-dfs-heartbeat", daemon=True
            )
            self._hb_thread.start()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def epoch(self) -> int:
        """This incarnation's epoch."""
        return self._sb.epoch

    def store(
        self, items: list[tuple[bytes, str, memoryview, int]]
    ) -> tuple[list[tuple[int, Entry]], bool]:
        """Write a batch of objects, then publish them with one log append.

        Batches whose writes return while another append runs are published
        together by the next append (group commit): one log write for the
        group, and a ``super`` check unless one passed less than
        ``super_recheck_s`` ago.

        Args:
            items: ``(key_hash, storage_key, payload, fmt_fp)`` per object.
                Keys already stored or in flight are skipped.

        Returns:
            ``(stored, ok)``: the published ``(item index, entry)`` pairs and
            whether every object that was not skipped was published.

        Raises:
            ValueError: An object exceeds ``max_object_bytes`` or a storage
                key exceeds ``MAX_KEY_BYTES``; nothing is written.
            PoolFencedError: The owner may not write or is closing.
        """
        for _, skey, src, _ in items:
            if object_bytes(src.nbytes) > self.max_object_bytes:
                raise ValueError(
                    "object of %d bytes exceeds max_object_bytes %d"
                    % (src.nbytes, self.max_object_bytes)
                )
            if len(skey.encode()) > fmt.MAX_KEY_BYTES:
                # Caught here, not in the append, which would fence the pool.
                raise ValueError("storage key longer than %d bytes" % fmt.MAX_KEY_BYTES)
        if self.recovering:
            return [], False
        plan: list[tuple[int, bytes, str, memoryview, Entry]] = []
        ok = True
        with self._lock:
            if self._closing:
                raise PoolFencedError("pool is closing")
            self._check_writable()
            self._stores += 1
            for i, (khash, skey, src, fp) in enumerate(items):
                if khash in self._index or khash in self._inflight:
                    continue
                need = fmt.round_up(object_bytes(src.nbytes), self.align)
                place = self._allocate(need)
                if place is None:
                    ok = False
                    break
                file, off = place
                gen = self._next_gen()
                crc = 0  # filled in below, outside the lock
                e = Entry(gen, 0, src.nbytes, fp, crc, file, off, need)
                self._inflight[khash] = e
                plan.append((i, khash, skey, src, e))

        try:
            written: list[tuple[int, bytes, str, Entry]] = []
            for n, (i, khash, skey, src, e) in enumerate(plan):
                # Past lease_s / 2 a successor may have replayed: no more writes.
                if self.fenced is not None or not self._lease_valid():
                    self._abandon([(k, x) for _, k, _, _, x in plan[n:]])
                    ok = False
                    break
                e = replace(e, crc=fmt.crc32(src, fmt.payload_seed(e.gen, khash)))
                try:
                    if write_object(self._data_fds[e.file], khash, e, src):
                        self._count("bounced_objects")
                    written.append((i, khash, skey, e))
                except OSError as err:
                    logger.exception("posix_dfs: write of %s failed", skey)
                    self._on_io_error(err)
                    ok = False
                    self._abandon([(khash, e)])
            # Never synced: data not yet visible to a reader is a miss (design §4.1).
            fault("store.after_data")
            if not written:
                return [], ok and not plan
            batch = _Batch(written)
            with self._pending_lock:
                self._pending.append(batch)
            with self._log_lock:
                # A leader that took the log lock first may have published us.
                if not batch.done:
                    self._commit()
            if not batch.published:
                return [], False
            return [(i, e) for i, _, _, e in written], ok and len(written) == len(plan)
        finally:
            with self._lock:
                self._stores -= 1
                self._stores_idle.notify_all()

    def lookup(self, khash: bytes, pin: bool = False) -> Optional[Entry]:
        """Return the entry of ``khash`` (pinning it when ``pin``), or None."""
        with self._lock:
            if self.fenced is not None:
                return None
            hit = self._index.get(khash)
            if hit is None:
                return None
            if pin:
                self._pins[khash] = self._pins.get(khash, 0) + 1
            return hit[0]

    def fence(self, why: str) -> None:
        """Stop writing and serving this pool until restart (lookups miss).

        Args:
            why: The reason, kept in ``fenced`` and logged.
        """
        self._fence(why)

    def unpin(self, khash: bytes) -> None:
        """Drop one pin of ``khash``; unknown keys are ignored."""
        with self._lock:
            n = self._pins.get(khash, 0) - 1
            if n > 0:
                self._pins[khash] = n
            else:
                self._pins.pop(khash, None)

    def read(
        self, khash: bytes, e: Entry, dst: memoryview, fmt_fp: int, t_resolve: float
    ) -> Optional[str]:
        """Validated read of an own object resolved at monotonic ``t_resolve``.

        A read that finishes ``G - delta`` or later after the entry was
        resolved is refused, as for peers: the extent may have been freed and
        reused meanwhile. An object that fails validation is deleted.

        Returns:
            None on success, else the miss reason (see ``read_object``;
            ``stale`` for the time check).
        """
        reason = read_object(self._data_fds[e.file], khash, e, dst, fmt_fp)
        fault("load.after_read")
        if reason is None and self.clock.monotonic() - t_resolve >= 0.9 * self.grace_s:
            reason = "stale"
        if reason == "einval":
            self._count("einval_errors")
        if reason in ("short", "header", "format", "generation", "crc"):
            logger.warning("posix_dfs: own object failed validation: %s", reason)
            with self._lock:
                same = self._index.get(khash, (None,))[0] == e
            if same:
                self.delete([khash], force=True)
        return reason

    def delete(
        self, khashes: list[bytes], force: bool = False
    ) -> list[tuple[bytes, Entry, str]]:
        """Delete objects: drop them from the index, append DEL, quarantine.

        Args:
            khashes: Keys to delete; unknown keys are ignored.
            force: Delete pinned keys too (self-heal of a corrupt object).

        Returns:
            ``(key_hash, entry, storage_key)`` of each key removed.
        """
        with self._log_lock:
            with self._lock:
                try:
                    self._check_writable()
                except PoolFencedError:
                    return []
                gone = []
                for k in khashes:
                    if k in self._index and (force or k not in self._pins):
                        e, skey, rec = self._index.pop(k)
                        self._live_rec_bytes -= rec
                        gone.append((k, e, skey))
            if not gone:
                return []
            try:
                self._check_super()
                self._append([fmt.encode_del(e.gen, k) for k, e, _ in gone])
            except PoolFencedError:
                # Maybe landed: the extents stay allocated until a restart.
                logger.exception("posix_dfs: DEL append failed")
                return gone
            deadline = self.clock.monotonic() + self._quarantine_s
            with self._lock:
                for _, e, _ in gone:
                    self._quarantine_push(deadline, e.file, e.off, e.alloc)
            self._maybe_rotate()
        return gone

    def live(self) -> list[tuple[bytes, str, Entry]]:
        """Return ``(key_hash, storage_key, entry)`` of own objects, oldest first."""
        with self._lock:
            items = [(k, s, e) for k, (e, s, _) in self._index.items()]
        return sorted(items, key=lambda t: t[2].gen)

    def rotate(self) -> None:
        """Rotate the manifest log now (normally triggered by its size or age)."""
        with self._log_lock:
            if self.recovering:
                raise PoolFencedError("unclean takeover still waiting")
            self._rotate()

    def heartbeat(self) -> None:
        """Check the superblock through the locked fd and bump the heartbeat.

        A higher epoch, a foreign boot nonce or an I/O error self-fences. A
        lower epoch (a zombie's late write) is overwritten. A lease that has
        already lapsed is never renewed: a successor may have waited it out.
        During an unclean takeover's wait nothing is written; the first
        heartbeat after it finishes the recovery. Also releases due log
        unlinks.
        """
        with self._log_lock:
            if self.fenced is not None or self._closed:
                return
            if self.recovering:
                if self.clock.boottime() >= self._ready_at:
                    try:
                        self._end_takeover_wait()
                    except PoolFencedError:
                        pass
                    except Exception as err:  # half-recovered: never write
                        logger.exception("posix_dfs: takeover recovery failed")
                        self._fence("takeover recovery failed: %r" % err)
                return
            t0 = self.clock.boottime()  # the lease counts from before the I/O
            if not self._lease_valid():
                self._fence("no successful heartbeat within lease_s/2")
                return
            try:
                seen = self._check_super()
                if self.fenced is not None:  # a store fenced during the read
                    return
                self._write_super(
                    replace(
                        self._sb,
                        seq=max(self._sb.seq, seen.seq if seen else 0) + 1,
                        heartbeat_ctr=self._sb.heartbeat_ctr + 1,
                    )
                )
            except PoolFencedError:
                return
            self._last_hb = t0
            now = self.clock.monotonic()
            due = [p for t, p in self._unlinks if t <= now]
            self._unlinks = [(t, p) for t, p in self._unlinks if t > now]
        for path in due:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError:
                logger.exception("posix_dfs: cannot unlink old log %s", path)

    def extents(self) -> dict[str, list[tuple[int, int, int]]]:
        """Return every extent by state, ``(file, offset, length)`` each.

        Test-only: the invariant tests (I7) use it; the adapter does not.
        States: ``live``, ``inflight``, ``quarantined``, ``free``. Together
        they partition every slab exactly once.
        """
        with self._lock:
            self._drain_quarantine()
            out: dict[str, list[tuple[int, int, int]]] = {
                "live": [(e.file, e.off, e.alloc) for e, _, _ in self._index.values()],
                "inflight": [(e.file, e.off, e.alloc) for e in self._inflight.values()],
                "quarantined": [(f, o, n) for _, f, o, n in self._quarantine],
                "free": [],
            }
            for slab, alloc in enumerate(self._allocs):
                file = slab % self.nfiles
                out["free"] += [(file, o, n) for o, n in alloc.free_extents()]
            return out

    def status(self) -> dict:
        """Return owner metrics for ``report_status``."""
        with self._lock:
            self._drain_quarantine()
            return {
                "pool_id": self.pool_id,
                "epoch": self._sb.epoch,
                "fenced": self.fenced,
                "capacity_bytes": self.capacity_bytes,
                "free_bytes": sum(a.free_bytes for a in self._allocs),
                "quarantined_bytes": self.quarantined_bytes,
                "log_name": self._sb.log_name,
                "heartbeat_age_s": self.clock.boottime() - self._last_hb,
                "recovering": self.recovering,
                **self.counters,
            }

    def close(self) -> None:
        """Drain stores, stop the heartbeat, sync, mark a clean close, release.

        New stores are refused at once (``PoolFencedError``); stores already
        running get ``lease_s / 2`` to finish. ``clean_close`` is written only
        once every store has returned and the data files and the log are
        synced, so a clean restart keeps every published object and no write
        of this owner lands after it: the next owner skips the takeover wait
        only then. A store still running after the drain fences the pool and
        leaves the close unclean. A heartbeat still stuck in I/O ``lease_s / 2``
        after the stop does too, and then every fd stays open until the
        process exits.
        """
        if self._closed:
            return
        with self._lock:
            self._closing = True
            # The heartbeat still runs, so a store's own lease check does not
            # stop it; one that outlasts lease_s / 2 is stuck in I/O.
            drained = self._stores_idle.wait_for(
                lambda: self._stores == 0, self.lease_s / 2
            )
        if not drained:
            self._fence("close: a store did not finish within lease_s / 2")
        self._stop.set()
        if self._hb_thread is not None:
            self._hb_thread.join(self.lease_s / 2)
            if self._hb_thread.is_alive():
                # Stuck in super I/O (a hung hard mount) while holding the log
                # lock: leave the close unclean and every fd open, as closing
                # one under its I/O could hand the number to another file.
                self._fence("close: the heartbeat did not stop within lease_s / 2")
                self._closed = True
                return
        with self._log_lock:
            self._closed = True
            # A takeover that never replayed must stay unclean for the next start.
            if self.fenced is None and not self.recovering:
                try:
                    self._check_writable(closing=True)
                    for fd in self._data_fds + [self._log_fd]:
                        os.fdatasync(fd)
                    self._check_super()
                    self._write_super(
                        replace(self._sb, seq=self._sb.seq + 1, clean_close=True)
                    )
                except (OSError, PoolFencedError):
                    logger.exception("posix_dfs: clean close not recorded")
        # A stuck store may still write: keep its data fds open (see _fence).
        self._release(close_data=drained)

    # ------------------------------------------------------------------
    # Startup and recovery
    # ------------------------------------------------------------------

    def _open(self) -> None:
        super_path = os.path.join(self.dir, "super")
        self._probe(super_path)
        self._super_fd = acquire_fd(super_path, create=True)
        try:
            fcntl.lockf(self._super_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as err:
            if err.errno in (errno.EAGAIN, errno.EACCES):
                raise PoolBusyError(
                    "pool %s is owned by another process" % self.dir
                ) from err
            if err.errno in _NO_LOCK_ERRNOS:
                raise fmt.MountRefusedError(
                    "fcntl locks do not work on %s: %s" % (self.dir, err)
                ) from err
            raise
        prev = fmt.read_super(self._super_fd)
        names = [n for n in os.listdir(self.dir) if LOG_NAME.fullmatch(n)]
        if prev is None:
            if names or any(n.startswith("data.") for n in os.listdir(self.dir)):
                raise PoolCorruptError(
                    "%s has pool files but no valid superblock; refusing to "
                    "reformat it" % self.dir
                )
        else:
            want = (fmt.FORMAT_VERSION, self.align, self.slab_bytes, self.nfiles)
            got = (prev.version, prev.align_bytes, prev.slab_bytes, prev.nfiles)
            if got != want:
                raise PoolMismatchError(
                    "%s: on disk (version, align_bytes, slab_bytes, nfiles) = %s, "
                    "configured %s" % (self.dir, got, want)
                )
        # Logs carry their writer's epoch in the name, so the new epoch needs
        # no replay; the replay checks the gens against it.
        epoch = max([prev.epoch if prev else 0] + [_log_epoch(n) for n in names]) + 1
        self._sb = Super(
            align_bytes=self.align,
            slab_bytes=self.slab_bytes,
            nfiles=self.nfiles,
            epoch=epoch,
            boot_nonce=secrets.randbits(64),
            seq=prev.seq if prev else 0,
            heartbeat_ctr=0,
            grace_ms=int(self.grace_s * 1000),
            clean_close=False,
            log_name=prev.log_name if prev else "",
            lease_ms=int(self.lease_s * 1000),
        )
        # A reader may still apply the old owner's G, and the old owner may
        # still write until its own lease / 2: honour the larger of each.
        self._quarantine_s = max(self.grace_s, prev.grace_ms / 1000 if prev else 0)
        self._old_lease_s = max(self.lease_s, prev.lease_ms / 1000 if prev else 0)
        # The new epoch is durable before any data write of this incarnation.
        self._last_hb = self.clock.boottime()
        self._write_both_supers()
        fault("start.epoch_written")
        # Data files appear only once a valid super exists, so a crash before
        # this point leaves a directory that still opens as a new pool.
        files_bytes = -(-self.nslabs // self.nfiles) * self.slab_bytes
        for k in range(self.nfiles):
            path = os.path.join(self.dir, "data.%d" % k)
            fd = fmt.open_file(path, os.O_RDWR | os.O_CREAT)
            self._data_fds.append(fd)
            if os.fstat(fd).st_size < files_bytes:
                os.ftruncate(fd, files_bytes)
        self._log_epoch = epoch
        self._log_n = -1
        self._allocs: list[ExtentAllocator] = []
        self._prev = prev
        if prev is not None and not prev.clean_close:
            # The old owner may still be writing (design §7.3): it stops at
            # heartbeat age lease_s / 2, so wait that out before replaying.
            self.recovering = True
            self._ready_at = self.clock.boottime() + self.takeover_wait_s()
            logger.info(
                "posix_dfs: pool %s epoch %d: unclean takeover, unavailable for %.1f s",
                self.pool_id,
                epoch,
                self.takeover_wait_s(),
            )
            return
        name = prev.log_name if prev else ""
        self._recover(name, self._replay(name))

    def takeover_wait_s(self) -> float:
        """Seconds an unclean takeover waits before it replays (design §7.3).

        It uses the larger of this and the old owner's ``lease_s``.
        """
        # lease_s / 2 with a clock-rate allowance, plus delta (0.1 G) for the
        # visibility of the epoch bump and 1 s of slack (design §7.3).
        return self._old_lease_s / 2 * 1.001 + 0.1 * self._quarantine_s + 1.0

    def _write_both_supers(self) -> None:
        """Write ``_sb`` into both slots, so no single late write hides it."""
        for _ in range(2):
            self._write_super(replace(self._sb, seq=self._sb.seq + 1))

    def _recover(
        self, log_name: str, replayed: tuple[dict[bytes, tuple[Entry, str]], int, bool]
    ) -> None:
        """Adopt ``replayed`` (``_replay(log_name)``), write the compacted log,
        then open for writes.

        Caller holds ``_log_lock`` (or is the constructor), so no delete or
        commit runs before the compacted log is in place; a store that comes
        first finds no allocator and fails.
        """
        live, max_gen = replayed[:2]
        if max_gen >> 32 >= self._sb.epoch:
            raise PoolCorruptError(
                "%s: log %s holds gens of epoch %d >= %d"
                % (self.dir, log_name, max_gen >> 32, self._sb.epoch)
            )
        self._log_born = self.clock.monotonic()
        with self._lock:
            for khash, (e, skey) in live.items():
                rec = len(fmt.encode_put(khash, e, skey))
                self._index[khash] = (e, skey, rec)
                self._live_rec_bytes += rec
        # Only now: the index is rebuilt. _rotate's writability check needs it.
        self.recovering = False
        self._rotate()  # compacted log, then super naming it
        # Readers can see silently dropped entries are gone only from here on;
        # an unclean takeover has already waited out the old owner.
        t0 = self.clock.monotonic()
        self._build_allocators(self._prev is not None, t0 + self._quarantine_s)
        current = self._sb.log_name
        self._unlinks = [
            (t0 + self._quarantine_s, os.path.join(self.dir, n))
            for n in os.listdir(self.dir)
            if LOG_NAME.fullmatch(n) and n != current
        ]
        prev = self._prev
        logger.info(
            "posix_dfs: pool %s epoch %d recovered %d objects (%s close, %d slabs)",
            self.pool_id,
            self._sb.epoch,
            len(self._index),
            "no previous"
            if prev is None
            else ("clean" if prev.clean_close else "unclean"),
            self.nslabs,
        )
        if self.on_recovered is not None:
            self.on_recovered()

    def _end_takeover_wait(self) -> None:
        """Finish an unclean takeover once the wait is over (caller: heartbeat).

        The wait counts only if both copies of this incarnation's ``super``
        survived it: a late write of the old owner over both slots could have
        renewed its lease, so it restarts the wait instead (design §7.3).
        """
        t0 = self.clock.boottime()
        seen = self._check_super()
        if seen is None or seen.epoch < self._sb.epoch:
            logger.warning(
                "posix_dfs: pool %s: an older owner overwrote super during the "
                "takeover wait; waiting again",
                self.pool_id,
            )
            self._sb = replace(self._sb, seq=max(self._sb.seq, seen.seq if seen else 0))
            self._write_both_supers()
            self._ready_at = self.clock.boottime() + self.takeover_wait_s()
            return
        self._write_super(
            replace(self._sb, seq=max(self._sb.seq, seen.seq) + 1, heartbeat_ctr=1)
        )
        self._last_hb = t0
        self._recover(*self._takeover_log())

    def _takeover_log(
        self,
    ) -> tuple[str, tuple[dict[bytes, tuple[Entry, str]], int, bool]]:
        """Pick and replay the log an unclean takeover adopts (design §6.1 step 5).

        The old owner may have rotated after our first super read, so the
        newest log of an older epoch is followed rather than the one super
        named, but only one whose compacted snapshot is complete (it reached
        its snapshot-end record): a rotation that failed or crashed before
        its fdatasync leaves a newer log that never became current. A newer
        complete log that super never named (a crash after its fdatasync)
        holds the same live set as the log before it, as no append follows a
        rotation that did not switch super. Without any complete log, the log
        super named is replayed.
        """
        names = [n for n in os.listdir(self.dir) if LOG_NAME.fullmatch(n)]
        older = [n for n in names if _log_epoch(n) < self._sb.epoch]
        for name in sorted(older, key=_log_id_of, reverse=True):
            replayed = self._replay(name)
            if replayed[2]:
                return name, replayed
            logger.warning(
                "posix_dfs: pool %s: %s has no complete snapshot; not replayed",
                self.pool_id,
                name,
            )
        name = self._prev.log_name if self._prev is not None else ""
        return name, self._replay(name)

    def _probe(self, super_path: str) -> None:
        """Check that O_DIRECT works here; refuse the mount if it does not.

        Buffered I/O is not coherent across clients: another client's page
        cache is not invalidated by our writes, so a stale cached page mixed
        with a new one would leave only the payload CRC between a reader and
        wrong bytes (design §7.2).

        Raises:
            MountRefusedError: O_DIRECT fails with EINVAL.
        """
        try:
            fd = fmt.open_file(super_path, os.O_RDWR | os.O_CREAT)
            try:
                fmt.probe_direct(fd, 2 * BLOCK)
            finally:
                os.close(fd)
        except OSError as err:
            if err.errno != errno.EINVAL:
                raise
            raise fmt.MountRefusedError(
                "posix_dfs: %s refuses O_DIRECT; O_DIRECT is required (buffered "
                "I/O is not coherent across clients)" % self.dir
            ) from err

    def _replay(
        self, log_name: str
    ) -> tuple[dict[bytes, tuple[Entry, str]], int, bool]:
        """Rebuild the live set from ``log_name`` ("" or a missing log: empty).

        A DEL cancels the PUT with the same gen; overlapping extents keep the
        higher gen; extents outside the configured slabs are dropped. Object
        headers are not read: loads verify them.

        Returns:
            ``(live, max_gen, complete)``; ``complete`` is whether the log's
            compacted snapshot reached its snapshot-end record.
        """
        live: dict[bytes, tuple[Entry, str]] = {}
        max_gen = 0
        if not log_name:
            return live, max_gen, False
        try:
            fd = fmt.open_file(os.path.join(self.dir, log_name), os.O_RDONLY)
        except FileNotFoundError:
            # Unlinked after the old owner rotated past it: nothing to keep.
            logger.warning("posix_dfs: log %s is gone; starting empty", log_name)
            return live, max_gen, False
        try:
            recs, _, _ = fmt.read_log(fd, _log_epoch(log_name), 0, 1 << 40)
        finally:
            os.close(fd)
        complete = False
        for rec in recs:
            if isinstance(rec, fmt.PutRecord):
                live[rec.khash] = (rec.entry, rec.key)
                max_gen = max(max_gen, rec.entry.gen)
            elif isinstance(rec, fmt.DelRecord):
                hit = live.get(rec.khash)
                if hit is not None and hit[0].gen == rec.gen:
                    del live[rec.khash]
            elif isinstance(rec, fmt.SnapshotEnd):
                complete = True
        by_file: dict[int, list[tuple[int, int, int, bytes]]] = {}
        for khash, (e, _) in list(live.items()):
            slab = self._slab_of(e.file, e.off)
            inside = (
                e.file < self.nfiles
                and slab < self.nslabs
                and self._slab_of(e.file, e.off + e.alloc - 1) == slab
                and e.off % self.align == 0
                and e.alloc % self.align == 0
            )
            if inside:
                by_file.setdefault(e.file, []).append(
                    (e.off, e.off + e.alloc, e.gen, khash)
                )
            else:
                del live[khash]
        # Live extents never overlap unless the log is damaged; keep the newer.
        # Sorted by offset, only the last kept extent can overlap the next one.
        for exts in by_file.values():
            exts.sort()
            last = exts[0]
            for x in exts[1:]:
                if x[0] < last[1]:
                    loser, last = (last, x) if x[2] > last[2] else (x, last)
                    del live[loser[3]]
                else:
                    last = x
        return live, max_gen, complete

    def _build_allocators(self, takeover: bool, deadline: float) -> None:
        """One allocator per slab; after a takeover all free space is quarantined."""
        used: dict[int, list[tuple[int, int]]] = {}
        for e, _, _ in self._index.values():
            used.setdefault(self._slab_of(e.file, e.off), []).append((e.off, e.alloc))
        allocs = []
        with self._lock:
            for slab in range(self.nslabs):
                base = (slab // self.nfiles) * self.slab_bytes
                alloc = ExtentAllocator(
                    base, self.slab_bytes, self.align, used.get(slab, ())
                )
                if takeover:
                    for off, n in alloc.free_extents():
                        alloc.remove_free_range(off, n)
                        self._quarantine_push(deadline, slab % self.nfiles, off, n)
                allocs.append(alloc)
            self._allocs = allocs

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _slab_of(self, file: int, off: int) -> int:
        return (off // self.slab_bytes) * self.nfiles + file

    def _next_gen(self) -> int:
        self._ctr += 1
        return self._sb.epoch << 32 | self._ctr

    def _check_writable(self, closing: bool = False) -> None:
        if self._closed and not closing:
            raise PoolFencedError("pool is closed")
        if self.fenced is not None:
            raise PoolFencedError(self.fenced)
        if self.recovering:
            raise PoolFencedError("unclean takeover still waiting")
        if not self._lease_valid():
            # Sticky: a successor may have waited the lease out and replayed.
            self._fence("no successful heartbeat within lease_s/2")
            raise PoolFencedError(self.fenced)

    def _lease_valid(self) -> bool:
        return self.clock.boottime() - self._last_hb < self.lease_s / 2

    def _allocate(self, need: int) -> Optional[tuple[int, int]]:
        """Pick a file round-robin, then the fullest slab of it that fits."""
        if not self._allocs:  # a deferred recovery has not built them yet
            return None
        self._drain_quarantine()
        start = self._rr
        self._rr = (self._rr + 1) % self.nfiles
        for i in range(self.nfiles):
            file = (start + i) % self.nfiles
            fits = [
                (a.free_bytes, slab)
                for slab in range(file, self.nslabs, self.nfiles)
                if (a := self._allocs[slab]).largest_free_extent >= need
            ]
            if fits:
                slab = min(fits)[1]
                off = self._allocs[slab].allocate(need)
                assert off is not None
                return file, off
        key = (
            "alloc_fail_quarantine"
            if self.quarantined_bytes >= need
            else "alloc_fail_other"
        )
        self.counters[key] += 1
        return None

    def _quarantine_push(self, deadline: float, file: int, off: int, n: int) -> None:
        heapq.heappush(self._quarantine, (deadline, file, off, n))
        self.quarantined_bytes += n

    def _drain_quarantine(self) -> None:
        now = self.clock.monotonic()
        while self._quarantine and self._quarantine[0][0] <= now:
            _, file, off, n = heapq.heappop(self._quarantine)
            self._allocs[self._slab_of(file, off)].free(off, n)
            self.quarantined_bytes -= n

    def _abandon(self, items: list[tuple[bytes, Entry]]) -> None:
        """Quarantine extents whose write may have partly landed."""
        deadline = self.clock.monotonic() + self._quarantine_s
        with self._lock:
            for khash, e in items:
                self._inflight.pop(khash, None)
                self._quarantine_push(deadline, e.file, e.off, e.alloc)
            self.counters["store_errors"] += len(items)

    def _count(self, name: str) -> None:
        with self._lock:
            self.counters[name] += 1

    def _on_io_error(self, err: OSError) -> None:
        if err.errno == errno.EINVAL:
            self._count("einval_errors")
        if err.errno in FENCE_ERRNOS:
            self._fence("I/O error: %s" % err)

    def _fence(self, why: str) -> None:
        # The fds stay open until close(): closing them under in-flight I/O
        # could let a reused fd number receive another file's writes.
        if self.fenced is None:
            self.fenced = why
            logger.error("posix_dfs: pool %s fenced: %s", self.pool_id, why)

    def _check_super(self) -> Optional[Super]:
        """Fence on a newer incarnation; return the copy that was read."""
        if self.fenced is not None:
            raise PoolFencedError(self.fenced)
        t0 = self.clock.boottime()
        try:
            seen = fmt.read_super(self._super_fd)
        except OSError as err:
            self._fence("super read failed: %s" % err)
            raise PoolFencedError(self.fenced) from err
        if seen is None:  # both copies torn: a newer owner cannot be ruled out
            self._fence("no valid super copy")
            raise PoolFencedError(self.fenced)
        if (
            seen.epoch > self._sb.epoch
            or (seen.epoch == self._sb.epoch and seen.boot_nonce != self._sb.boot_nonce)
        ):
            self._fence("superseded by epoch %d" % seen.epoch)
            raise PoolFencedError(self.fenced)
        if seen is not None and seen.epoch < self._sb.epoch:
            logger.warning(
                "posix_dfs: super of %s had lower epoch %d; rewriting",
                self.pool_id,
                seen.epoch,
            )
        self._super_ok_at = t0
        return seen

    def _write_super(self, sb: Super) -> None:
        """Write ``sb`` and adopt it only once it is durable.

        A failed write fences: the block may or may not have landed, so the
        owner no longer knows which log readers follow.
        """
        try:
            fmt.write_super(self._super_fd, sb)
        except OSError as err:
            self._fence("super write failed: %s" % err)
            raise PoolFencedError(self.fenced) from err
        self._sb = sb

    def _append(self, recs: list[bytes]) -> None:
        """Append records as fresh sealed blocks and sync them.

        Any failure fences: the blocks may have landed, and reusing their
        block numbers would hide them from readers that already applied
        them, or leave abandoned PUTs valid behind a shorter rewrite.
        """
        try:
            data = fmt.pack_blocks(recs, self._log_epoch, self._log_next)
            if self._log_next + len(data) // BLOCK > self._log_cap:
                self._rotate()
                data = fmt.pack_blocks(recs, self._log_epoch, self._log_next)
            buf = fmt.aligned_buffer(len(data))
            buf[:] = data
            fmt.pwrite_full(self._log_fd, [buf], self._log_next * BLOCK, len(data))
            os.fdatasync(self._log_fd)
        except Exception as err:
            self._fence("log append failed: %r" % err)
            raise PoolFencedError(self.fenced) from err
        self._log_next += len(data) // BLOCK

    def _commit(self) -> None:
        """Publish every waiting store batch with one append.

        Caller holds ``_log_lock``. Every batch taken is marked done before the
        lock is released: published, or abandoned when the writability or
        super check or the append fails (design §4, group commit). A failure
        after the append started fences, as the PUTs may have landed.
        """
        with self._pending_lock:
            group, self._pending = self._pending, []
        appended = False
        try:
            recs = [
                [fmt.encode_put(k, e, s) for _, k, s, e in b.written] for b in group
            ]
            self._check_writable()
            # Insurance, not the fence (design §4 step 4); heartbeat, rotation
            # and close always read super.
            if self.clock.boottime() - self._super_ok_at >= self.super_recheck_s:
                self._check_super()
            appended = True  # from here the PUTs may have landed
            self._append([r for rs in recs for r in rs])
            fault("store.after_put")
            with self._lock:
                for b, rs in zip(group, recs, strict=True):
                    for (_, khash, skey, e), rec in zip(b.written, rs, strict=True):
                        del self._inflight[khash]
                        self._index[khash] = (e, skey, len(rec))
                        self._live_rec_bytes += len(rec)
                    b.published = True
        except PoolFencedError:
            logger.exception("posix_dfs: PUT publish refused or failed")
        finally:
            if appended and not all(b.published for b in group):
                # Landed PUTs name these extents: no write may reuse them.
                self._fence("publish failed after the PUT append")
            for b in group:
                if not b.published:
                    self._abandon([(k, e) for _, k, _, e in b.written])
                b.done = True
        if all(b.published for b in group):
            self._maybe_rotate()

    def _maybe_rotate(self) -> None:
        now = self.clock.monotonic()
        if now < self._rotate_retry_at:
            return
        live_blocks = -(-self._live_rec_bytes // (BLOCK - 64))
        too_long = self._log_next > max(MIN_ROTATE_BLOCKS, 4 * live_blocks)
        too_old = now - self._log_born > ROTATE_AGE_S
        if too_long or too_old:
            try:
                self._rotate()
            except PoolFencedError:
                logger.exception("posix_dfs: log rotation failed; pool fenced")
            except OSError as err:
                self._on_io_error(err)  # EIO, ESTALE, ...: fence as a store does
                if self.fenced is not None:
                    logger.exception("posix_dfs: log rotation failed; pool fenced")
                    return
                # Each attempt writes a whole new log: on a full filesystem,
                # retrying after every commit would only add I/O.
                logger.exception(
                    "posix_dfs: log rotation failed; next try in %.0f s",
                    ROTATE_RETRY_S,
                )
                self._rotate_retry_at = self.clock.monotonic() + ROTATE_RETRY_S

    def _rotate(self) -> None:
        """Write a compacted log of the live set and switch ``super`` to it.

        Caller holds ``_log_lock`` (or is the constructor). No record is
        appended to the new log before the ``super`` write naming it. A
        failure before that ``super`` write removes the new log (or fences
        if it cannot), so no complete log newer than the current one is left
        for a takeover to replay (``_takeover_log``).
        """
        live = self.live()  # copies under _lock, sorts outside it
        recs = [fmt.encode_put(k, e, s) for k, s, e in live]
        recs.append(fmt.encode_snapshot_end())
        data = fmt.pack_blocks(recs, self._log_epoch, 0)
        cap = max(LOG_BLOCKS, 8 * (len(data) // BLOCK))
        n = self._log_n + 1
        while True:
            name = "log.%d.%d" % (self._log_epoch, n)
            try:
                fd = fmt.open_file(
                    os.path.join(self.dir, name),
                    os.O_RDWR | os.O_CREAT | os.O_EXCL,
                )
                break
            except FileExistsError:
                n += 1
        path = os.path.join(self.dir, name)
        self._log_n = n  # names are never reused, also after a failure here
        try:
            fault("rotate.created")
            # Written, not ftruncate'd: appends then overwrite allocated blocks,
            # so a full filesystem or quota fails stores (and rotations), not
            # the log append (which fences). 0xFF, not zeros, so zero-detecting
            # storage keeps the blocks; they fail the block CRC like a hole.
            # shortcut: no guarantee on copy-on-write or deduplicating backends.
            fill = fmt.aligned_buffer(LOG_FILL_CHUNK)
            fill[:] = b"\xff" * LOG_FILL_CHUNK
            view = memoryview(fill)
            for off in range(len(data), cap * BLOCK, LOG_FILL_CHUNK):
                chunk = min(LOG_FILL_CHUNK, cap * BLOCK - off)
                fmt.pwrite_full(fd, [view[:chunk]], off, chunk)
            if data:
                buf = fmt.aligned_buffer(len(data))
                buf[:] = data
                fmt.pwrite_full(fd, [buf], 0, len(data))
            os.fdatasync(fd)
            fault("rotate.log_written")  # also fires for the compacted log at start
            self._check_writable()
            self._check_super()
        except BaseException:
            try:
                os.close(fd)  # NFS may report a deferred ENOSPC here
            finally:
                self._discard_log(path)
            raise
        try:
            self._write_super(replace(self._sb, seq=self._sb.seq + 1, log_name=name))
        except BaseException:
            # Fenced: the block may have landed and name this log, so keep it.
            os.close(fd)
            raise
        fault("rotate.super_switched")
        old = self._log_fd
        old_name = self._log_path_name if old >= 0 else None
        self._log_fd, self._log_path_name = fd, name
        self._log_next = len(data) // BLOCK
        self._log_cap = cap
        self._log_born = self.clock.monotonic()
        if old >= 0:
            self.counters["rotations"] += 1
            self._unlinks.append(
                (
                    self.clock.monotonic() + self._quarantine_s,
                    os.path.join(self.dir, old_name),
                )
            )
            # The switch is done and the fd is freed even on error (Linux):
            # failing here would fence or back off a rotation that succeeded.
            try:
                os.close(old)
            except OSError:
                logger.exception("posix_dfs: cannot close old log %s", old_name)

    def _discard_log(self, path: str) -> None:
        """Unlink a log whose rotation failed before super named it.

        A fenced owner appends nothing more, so its new log holds the same
        live set as the current one and is kept.
        """
        if self.fenced is not None:
            return
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError as err:
            # A complete snapshot left behind would look newer than the log
            # later appends go to; stop appending instead (design §6.2).
            logger.exception("posix_dfs: cannot remove unused log %s", path)
            self._fence("cannot remove unused log: %s" % err)

    def _heartbeat_loop(self) -> None:
        while not self._stop.wait(self._heartbeat_wait_s()):
            try:
                self.heartbeat()
            except Exception:
                logger.exception("posix_dfs: heartbeat failed")

    def _heartbeat_wait_s(self) -> float:
        if self.recovering and self.fenced is None:
            return max(
                0.01, min(self.lease_s / 6, self._ready_at - self.clock.boottime())
            )
        return self.lease_s / 6

    def _release(self, close_data: bool = True) -> None:
        if close_data:
            for fd in self._data_fds:
                os.close(fd)
            self._data_fds = []
        if self._log_fd >= 0:
            os.close(self._log_fd)
            self._log_fd = -1
        if self._super_fd >= 0:
            release_fd(os.path.join(self.dir, "super"))  # drops the lock: last
            self._super_fd = -1
        with _fd_lock:
            _owned.discard(os.path.realpath(self.dir))
