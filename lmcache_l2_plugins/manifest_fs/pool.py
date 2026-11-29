# SPDX-License-Identifier: Apache-2.0
"""The owner side of a manifest_fs pool: segments, the manifest log, eviction.

One LMCache server owns one pool and is its only writer. Objects are appended
to segment files; a byte range is written once, by the start whose epoch and
nonce the segment's name carries, and never rewritten. A PUT record is
appended (and synced, group commit) only after the object's write returned.
Space comes back only by dropping a whole segment, oldest first: the DROP
record is appended, then the file is unlinked. Nothing is reused, so a
reader with an old index reads that object's bytes or gets an error; every
read checks the header and the payload CRC (design
``docs/design/manifest_fs/shared-l2.md``).
"""

# Future
from __future__ import annotations

# Standard
from collections import OrderedDict
from typing import Any, Callable, Optional
import errno
import fcntl
import logging
import mmap
import os
import secrets
import threading
import time

# First Party
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs.format import (
    BLOCK,
    Entry,
    PoolBusyError,
    SegId,
    Super,
)

logger = logging.getLogger(__name__)

# Segments per pool the size targets: fewer, larger segments make whole-segment
# eviction coarse (about 1 point of hit rate below ~60 segments in simulation).
SEGMENTS_PER_POOL = 128
MIN_SEGMENT_BYTES = 64 << 20
MAX_SEGMENT_BYTES = 1 << 30
LOG_MIN_BLOCKS = 1024
# close() waits this long for a log write in progress before leaving its fds.
CLOSE_LOG_WAIT_S = 5.0
# After a failed append or rotation, a new log is tried at most this often.
ROTATE_RETRY_S = 1.0

# Test-only seam, never set in production: called with a crash-point name at
# each ordering step. Tests set it (in a subprocess) to kill the process there.
fault_hook: Optional[Callable[[str], None]] = None


def fault(point: str) -> None:
    """Call ``fault_hook`` at a named crash point, if a test set one (test-only)."""
    if fault_hook is not None:
        fault_hook(point)


_owned_lock = threading.Lock()
_owned: set[str] = set()  # pool directories an OwnerPool of this process holds

_tls = threading.local()
_ZERO_BLOCK = memoryview(bytes(BLOCK))


def _block_buffers() -> tuple[mmap.mmap, mmap.mmap]:
    """This thread's two reusable 4 KiB O_DIRECT buffers: header, last block."""
    bufs = getattr(_tls, "blocks", None)
    if bufs is None:
        # A fresh mmap per object cost about 6 % of CPU in 4 MiB stores.
        bufs = _tls.blocks = (fmt.aligned_buffer(BLOCK), fmt.aligned_buffer(BLOCK))
    return bufs


def write_object(fd: int, khash: bytes, e: Entry, src: memoryview) -> None:
    """Write header and payload of ``e`` with one ``pwritev``.

    ``src`` must be page-aligned (an L1 buffer); only the last partial block
    goes through a bounce buffer.
    """
    hdr, pad = _block_buffers()
    hdr[:] = fmt.encode_header(khash, e)
    prefix = e.length // BLOCK * BLOCK
    tail = e.length - prefix
    iov: list[Any] = [hdr] + ([src[:prefix]] if prefix else [])
    if tail:
        pad[:tail] = src[prefix:]
        pad[tail:] = _ZERO_BLOCK[tail:]
        iov.append(pad)
    fmt.pwrite_full(fd, iov, e.off, e.alloc)


def read_object(
    fd: int, khash: bytes, e: Entry, dst: memoryview, fmt_fp: int
) -> Optional[str]:
    """Read and validate one object into ``dst``.

    Accepts only an exact-length read whose header equals ``e`` and whose
    seeded payload CRC matches; ``dst`` must be exactly ``e.length`` bytes
    with fingerprint ``fmt_fp``. Bytes outside ``dst`` are never written; on
    a miss ``dst`` may hold garbage.

    Returns:
        None on success, else the miss reason: ``length``, ``fmt``, ``short``,
        ``header``, ``crc``, ``einval`` or ``errno``.
    """
    if dst.nbytes != e.length:
        return "length"
    if fmt_fp != e.fmt_fp:
        return "fmt"
    hdr, bounce = _block_buffers()
    prefix = e.length // BLOCK * BLOCK
    tail = e.length - prefix
    iov: list[Any] = [hdr] + ([dst[:prefix]] if prefix else [])
    if tail:
        iov.append(bounce)
    try:
        n = os.preadv(fd, iov, e.off)
    except OSError as err:
        return "einval" if err.errno == errno.EINVAL else "errno"
    if n != e.alloc:
        return "short"
    if not fmt.header_matches(hdr, khash, e):
        return "header"
    crc = fmt.payload_crc(dst[:prefix], e.seg, e.off, khash)
    crc = fmt.crc32(memoryview(bounce)[:tail], crc)
    if crc != e.crc:
        return "crc"
    if tail:
        dst[prefix:] = memoryview(bounce)[:tail]
    return None


def _fsync_dir(path: str) -> None:
    """Make the names in directory ``path`` durable."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _makedirs(path: str) -> None:
    """``os.makedirs`` that survives another client creating a parent first.

    That client's mkdir can make ours fail with EEXIST, and then the next
    level with ENOENT while this client still caches the parent's absence
    (NFS); listing the parent again refreshes it.
    """
    for attempt in range(3):
        try:
            os.makedirs(path, exist_ok=True)
            return
        except FileNotFoundError:
            if attempt == 2:
                raise
            os.listdir(os.path.dirname(os.path.dirname(path)))


def _unlink(path: str) -> None:
    """Unlink a file that is no longer needed; a failure only leaks space."""
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        logger.exception("manifest_fs: cannot remove %s", path)


class _Batch:
    """Records waiting for the next group commit, and the entries they publish."""

    def __init__(
        self, recs: list[bytes], puts: Optional[list[tuple[bytes, str, Entry]]] = None
    ) -> None:
        self.recs = recs
        self.puts = puts or []
        self.done = False
        self.ok = False


class OwnerPool:
    """One server's pool: append, publish, drop whole segments.

    Thread safety: every public method may be called from any thread.
    """

    def __init__(
        self,
        root: str,
        pool_id: str,
        capacity_bytes: int,
        streams: int = 4,
    ) -> None:
        """Open or create the pool and replay its newest manifest.

        Args:
            root: Namespace directory.
            pool_id: This server's pool.
            capacity_bytes: Bytes of segments kept; the oldest go to make room.
            streams: Segments open for appends at once; objects go round-robin,
                so concurrent stores write different files (a server may
                serialize writes to one file).

        Raises:
            ValueError: The capacity is too small for ``streams``.
            PoolBusyError: Another live server holds the pool's lock.
            MountRefusedError: O_DIRECT does not work on the mount.
            OSError: An I/O failed.
        """
        target = fmt.round_up(capacity_bytes // SEGMENTS_PER_POOL, BLOCK)
        self.segment_bytes = min(max(target, MIN_SEGMENT_BYTES), MAX_SEGMENT_BYTES)
        self.max_segment_bytes = capacity_bytes // (streams + 2) // BLOCK * BLOCK
        if self.max_segment_bytes < 4 * BLOCK:
            raise ValueError("capacity_bytes is too small for %d streams" % streams)
        # A segment holds at least two objects of the largest size.
        self.max_object_bytes = self.max_segment_bytes // 2 - BLOCK
        self.root, self.pool_id = root, pool_id
        self.dir = os.path.join(root, "pools", pool_id)
        self.capacity_bytes = capacity_bytes
        # Set while the manifest log cannot be written; stores fail until a
        # later commit manages to start a new log.
        self.log_error: Optional[str] = None
        self._superseded = 0  # epoch of a later start found in super
        self._unsettled: list[str] = []  # logs a failed super write may name
        self._rotate_after = 0.0
        self._prev_log = ""  # named by the other super copy: kept one rotation
        # Called with (storage keys, sizes) of published objects while their
        # segments cannot drop yet, so a drop is never reported before them.
        self.on_stored: Optional[Callable[[list[str], list[int]], None]] = None
        self.on_dropped: Optional[Callable[[list[str], list[int]], None]] = None
        self._lock = threading.Lock()  # index, segments, placement, fds
        self._log_lock = threading.Lock()  # appends and rotation
        self._pending_lock = threading.Lock()
        self._evict_lock = threading.Lock()  # one evictor at a time
        self._pending: list[_Batch] = []
        self._index: dict[bytes, tuple[Entry, str]] = {}
        self._segs: OrderedDict[SegId, list[bytes]] = OrderedDict()  # oldest first
        self._seg_size: dict[SegId, int] = {}
        self._seg_fds: dict[SegId, int] = {}
        self._open: list[Optional[list]] = [None] * streams  # [segment, next offset]
        # Segments with a store between placement and publish: never dropped.
        self._writing: dict[SegId, int] = {}
        self._placing: set[bytes] = set()  # keys between placement and publish
        self._rr = 0
        self._seg_n = 0
        self._closed = False
        self.counts = {"dropped_segments": 0, "sealed": 0}
        _makedirs(self.dir)
        # fcntl locks never conflict within a process: guard a second owner here.
        self._real_dir = os.path.realpath(self.dir)
        with _owned_lock:
            if self._real_dir in _owned:
                raise PoolBusyError("%s is owned in this process" % self.dir)
            _owned.add(self._real_dir)
        self._lock_fd = self._super_fd = self._log_fd = -1
        self._released = False
        try:
            # Readers never open this file: closing any fd of a locked file
            # would drop this process's fcntl lock.
            self._lock_fd = os.open(
                os.path.join(self.dir, "lock"), os.O_RDWR | os.O_CREAT, 0o644
            )
            try:
                self._super_fd = fmt.open_file(
                    os.path.join(self.dir, "super"), os.O_RDWR | os.O_CREAT
                )
            except OSError as err:
                if err.errno == errno.EINVAL:
                    raise fmt.MountRefusedError(
                        "%s has no O_DIRECT" % self.dir
                    ) from err
                raise
            self._start()
        except BaseException:
            self._release_ownership()
            raise

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def epoch(self) -> int:
        """This start's epoch."""
        return self._sb.epoch

    def store(
        self, items: list[tuple[bytes, str, memoryview, int]]
    ) -> tuple[list[tuple[int, Entry]], bool]:
        """Write a batch, then publish it with one synced append (group commit).

        When an object needs a new segment that would take the pool above
        ``capacity_bytes``, the oldest segment that no store is using is
        dropped first.

        Args:
            items: ``(key_hash, storage_key, payload, fmt_fp)`` per object;
                indexed keys are skipped (they count as stored).

        Returns:
            ``(stored, ok)``: indices and entries of the published objects;
            ``ok`` is False if an object was not published: a write or the
            publish failed, the pool is full of segments still being written,
            or a concurrent store of the same key has not published it yet.

        Raises:
            ValueError: An object exceeds ``max_object_bytes`` or a key
                exceeds ``fmt.MAX_KEY_BYTES``; nothing is written.
        """
        for _, skey, src, _ in items:
            if src.nbytes > self.max_object_bytes:
                raise ValueError(
                    "object of %d bytes exceeds max_object_bytes %d"
                    % (src.nbytes, self.max_object_bytes)
                )
            if len(skey.encode()) > fmt.MAX_KEY_BYTES:
                raise ValueError("storage key longer than %d bytes" % fmt.MAX_KEY_BYTES)
        if self.log_error is not None:
            # Nothing could be published: try a new log first, else fail
            # before writing data or dropping segments for it.
            with self._log_lock:
                if self._closed or (
                    self.log_error is not None and not self._try_rotate()
                ):
                    return [], False
        placed: list[tuple[int, bytes, str, memoryview, Entry]] = []
        ok, n = True, 0
        try:
            while True:
                with self._lock:
                    if self._closed or self._superseded:
                        return [], False
                    for khash, skey, src, fp in items[n:]:
                        if khash in self._index:
                            n += 1
                            continue
                        if khash in self._placing:  # a concurrent store has it
                            ok = False
                            n += 1
                            continue
                        at = self._place(src.nbytes, fp)
                        if at is None:  # needs a new segment beyond the capacity
                            seen = self.counts["dropped_segments"]
                            break
                        self._placing.add(khash)
                        placed.append((n, khash, skey, src, at))
                        n += 1
                if n == len(items):
                    break
                if not self._evict_one(seen):  # nothing can drop: the rest fail
                    ok = False
                    break
            stored, published = self._write_and_publish(placed)
            if stored and self.on_stored is not None:
                skeys = {i: skey for i, _, skey, _, _ in placed}
                self.on_stored(
                    [skeys[i] for i, _ in stored], [e.alloc for _, e in stored]
                )
            return stored, ok and published
        finally:
            self._release(placed)

    def _release(self, placed: list[tuple[int, bytes, str, memoryview, Entry]]) -> None:
        """End a store's hold on its segments and keys."""
        late, empty = [], []
        with self._lock:  # their segments may drop from now on
            for _, khash, _, _, _ in placed:
                self._placing.discard(khash)
            open_segs = {c[0] for c in self._open if c is not None}
            for *_, at in placed:
                seg = at.seg
                self._writing[seg] -= 1
                if self._writing[seg]:
                    continue
                del self._writing[seg]
                if seg not in open_segs and not self._segs.get(seg):
                    # Left behind with nothing published (failed writes, a
                    # full filesystem): remove it now, or it would count
                    # against the capacity and push published segments out.
                    self._segs.pop(seg, None)
                    self._seg_size.pop(seg, None)
                    empty.append(seg)
                    if seg in self._seg_fds:
                        late.append(self._seg_fds.pop(seg))
                elif self._closed and seg in self._seg_fds:
                    late.append(self._seg_fds.pop(seg))
        for fd in late:
            os.close(fd)
        for seg in empty:
            _unlink(os.path.join(self.dir, fmt.seg_name(seg)))

    def _write_and_publish(
        self, placed: list[tuple[int, bytes, str, memoryview, Entry]]
    ) -> tuple[list[tuple[int, Entry]], bool]:
        ok = True
        written = []
        for i, khash, skey, src, at in placed:
            crc = fmt.payload_crc(src, at.seg, at.off, khash)
            e = Entry(at.seg, at.off, at.length, at.fmt_fp, crc)
            try:
                write_object(self._seg_fd(e.seg), khash, e, src)
            except OSError:
                logger.exception("manifest_fs: segment write failed; sealing it")
                self._seal(e.seg)  # its failed range is never written again
                ok = False
                continue
            written.append((i, khash, skey, e))
        fault("store.after_data")
        batch = _Batch(
            [fmt.encode_put(k, e, s) for _, k, s, e in written],
            [(k, s, e) for _, k, s, e in written],
        )
        if written:
            self._commit(batch)
        fault("store.after_put")
        stored = [(i, e) for i, _, _, e in written] if batch.ok else []
        return stored, ok and (batch.ok or not written)

    def lookup(self, khash: bytes) -> Optional[Entry]:
        """The entry of an own key, or None."""
        with self._lock:
            got = self._index.get(khash)
            return got[0] if got else None

    def read(
        self, khash: bytes, e: Entry, dst: memoryview, fmt_fp: int
    ) -> Optional[str]:
        """Read an own object (see ``read_object``)."""
        try:
            fd = self._seg_fd(e.seg)
        except (OSError, KeyError):
            return "errno"  # its segment dropped meanwhile
        return read_object(fd, khash, e, dst, fmt_fp)

    def discard(self, khash: bytes, e: Entry) -> Optional[str]:
        """Delete entry ``e`` of ``khash`` if it is still current (self-heal).

        Returns:
            The storage key if the entry was removed, else None.
        """
        with self._lock:
            got = self._index.get(khash)
            if got is None or got[0] != e:
                return None
            del self._index[khash]
        self._commit(_Batch([fmt.encode_del(khash, e)]))
        return got[1]

    def delete(self, khashes: list[bytes]) -> list[tuple[bytes, Entry, str]]:
        """Forget keys; their space comes back when their segment drops.

        A DEL that cannot be written is only logged: after a restart the key
        is back, with its own valid bytes.

        Returns:
            ``(key_hash, entry, storage_key)`` of each key that was indexed.
        """
        gone = []
        with self._lock:
            for k in khashes:
                got = self._index.pop(k, None)
                if got is not None:
                    gone.append((k, got[0], got[1]))
        if gone:
            self._commit(_Batch([fmt.encode_del(k, e) for k, e, _ in gone]))
        return gone

    def live(self) -> list[tuple[bytes, str, Entry]]:
        """Every indexed object, oldest segment first."""
        with self._lock:
            # A segment lists a key once per PUT: stored, deleted, stored again.
            return [
                (k, self._index[k][1], self._index[k][0])
                for seg, keys in self._segs.items()
                for k in dict.fromkeys(keys)
                if k in self._index and self._index[k][0].seg == seg
            ]

    def status(self) -> dict:
        """Pool metrics for ``report_status``."""
        with self._lock:
            return {
                "log_error": self.log_error,
                "objects": len(self._index),
                "segments": len(self._segs),
                "used_bytes": sum(self._seg_size.values()),
                **self.counts,
            }

    def close(self) -> None:
        """Stop storing and release the fds and the lock (no clean-close mark)."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            # A store still writing keeps its segment's fd; the last writer
            # closes it, so no fd number is reused under a running write.
            fds = [fd for s, fd in self._seg_fds.items() if s not in self._writing]
            self._seg_fds = {
                s: fd for s, fd in self._seg_fds.items() if s in self._writing
            }
        for fd in fds:
            try:
                os.close(fd)
            except OSError:
                logger.exception("manifest_fs: closing a segment failed")
        # A commit stuck in the filesystem holds _log_lock: then that commit
        # closes the log and super fds and releases the pool when it returns
        # (closing them under it could hand the numbers to other files).
        if self._log_lock.acquire(timeout=CLOSE_LOG_WAIT_S):
            try:
                self._release_ownership()
            finally:
                self._log_lock.release()
        else:
            logger.warning("manifest_fs: a log write is stuck; the pool stays owned")

    # ------------------------------------------------------------------
    # Start and replay
    # ------------------------------------------------------------------

    def _start(self) -> None:
        try:
            fcntl.lockf(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as err:
            if err.errno in (errno.EAGAIN, errno.EACCES):
                raise PoolBusyError("%s is owned by a live server" % self.dir) from err
            # Liveness only: two owners waste space and miss, never mix bytes.
            logger.warning("manifest_fs: no fcntl lock on %s (%s)", self.dir, err)
        if not fmt.O_DIRECT:
            raise fmt.MountRefusedError("this platform has no O_DIRECT")
        try:
            fmt.probe_direct(self._super_fd, 2 * BLOCK)
        except OSError as err:
            if err.errno == errno.EINVAL:
                raise fmt.MountRefusedError("%s has no O_DIRECT" % self.dir) from err
            raise
        copies = fmt.read_supers(self._super_fd)
        for c in copies:
            if c.version != fmt.FORMAT_VERSION:
                raise fmt.PoolCorruptError(
                    "%s has format version %d" % (self.dir, c.version)
                )
        names = os.listdir(self.dir)
        # Above every epoch on disk too: with both super copies torn, readers
        # that saw the old one still follow (they ignore an older epoch).
        epochs = [
            int(m.group(1))
            for m in (
                fmt.LOG_NAME.fullmatch(n) or fmt.SEG_NAME.fullmatch(n) for n in names
            )
            if m
        ]
        # The newest copy whose log opens: the newer one may name a log that
        # a failed super write left unsettled and that was removed since.
        # Only a replay of the newest copy removes files: after a fallback the
        # newer log may still appear (a transient ENOENT), and its segments
        # must survive until a start can read it.
        prev = next(
            (
                c
                for c in copies
                if c.log_name and self._replay(c, collect=c is copies[0])
            ),
            None,
        )
        collect = not copies or prev is copies[0]
        self._sb = Super(
            seq=prev.seq if prev else 0,
            epoch=max([0] + [c.epoch for c in copies] + epochs) + 1,
            nonce=secrets.randbits(63),
            # The replayed log: the first rotation keeps it as the previous one.
            log_name=prev.log_name if prev else "",
        )
        if not copies:  # nothing names the segments any more
            for n in names:
                if fmt.SEG_NAME.fullmatch(n):
                    _unlink(os.path.join(self.dir, n))
        if collect:  # before the new log is written: a full mount has room for it
            for n in os.listdir(self.dir):
                if fmt.LOG_NAME.fullmatch(n) and n != self._sb.log_name:
                    _unlink(os.path.join(self.dir, n))  # readers see no more appends
        self._log_n = -1
        with self._log_lock:
            self._rotate()
        logger.info(
            "manifest_fs: pool %s epoch %d: %d objects in %d segments",
            self.pool_id,
            self._sb.epoch,
            len(self._index),
            len(self._segs),
        )

    def _replay(self, prev: Super, collect: bool) -> bool:
        """Index the log ``prev`` names; False if that log does not exist.

        ``collect`` also removes the segments the log does not name.
        """
        try:
            fd = fmt.open_file(os.path.join(self.dir, prev.log_name), os.O_RDONLY)
        except FileNotFoundError:
            return False
        try:
            recs, _ = fmt.read_log(fd, prev, 0)
        except ValueError as err:
            raise fmt.PoolCorruptError("%s: %s" % (prev.log_name, err)) from err
        finally:
            os.close(fd)
        present = {n for n in os.listdir(self.dir) if fmt.SEG_NAME.fullmatch(n)}
        for rec in recs:
            if rec[0] == fmt.REC_PUT:
                _, khash, e, skey = rec
                if fmt.seg_name(e.seg) in present:
                    self._index[khash] = (e, skey)
                    self._segs.setdefault(e.seg, []).append(khash)
            elif rec[0] == fmt.REC_DROP:
                for k in self._segs.pop(rec[1], []):
                    got = self._index.get(k)
                    if got is not None and got[0].seg == rec[1]:
                        del self._index[k]
            elif rec[0] == fmt.REC_DEL:
                got = self._index.get(rec[1])
                if got is not None and (got[0].seg, got[0].off) == rec[2:4]:
                    del self._index[rec[1]]
        for seg in self._segs:
            path = os.path.join(self.dir, fmt.seg_name(seg))
            self._seg_size[seg] = os.stat(path).st_size
        # Segments the log no longer names: leftovers of earlier starts (or a
        # concurrent owner's, which then only misses).
        if collect:
            for n in present - {fmt.seg_name(s) for s in self._segs}:
                _unlink(os.path.join(self.dir, n))
        return True

    # ------------------------------------------------------------------
    # Placement and segment files
    # ------------------------------------------------------------------

    def _place(self, length: int, fp: int) -> Optional[Entry]:
        """Next offset in the next open segment; caller holds ``_lock``.

        Returns None if that needs a new segment beyond ``capacity_bytes``.
        """
        size = BLOCK + fmt.round_up(length, BLOCK)
        slot = self._rr % len(self._open)
        cur = self._open[slot]
        if cur is None or cur[1] + size > self._seg_size[cur[0]]:
            want = min(max(self.segment_bytes, 4 * size), self.max_segment_bytes)
            want = fmt.round_up(max(want, size), BLOCK)
            if sum(self._seg_size.values()) + want > self.capacity_bytes:
                return None
            self._seg_n += 1
            seg = (self._sb.epoch, self._sb.nonce, self._seg_n)
            self._seg_size[seg] = want
            self._segs[seg] = []
            cur = self._open[slot] = [seg, 0]
        self._rr += 1
        e = Entry(cur[0], cur[1], length, fp, 0)
        cur[1] += size
        self._writing[cur[0]] = self._writing.get(cur[0], 0) + 1
        return e

    def _seal(self, seg: SegId) -> None:
        with self._lock:
            for i, cur in enumerate(self._open):
                if cur is not None and cur[0] == seg:
                    self._open[i] = None
                    # It counts only what was placed in it from now on.
                    self._seg_size[seg] = max(cur[1], BLOCK)
                    self.counts["sealed"] += 1

    def _seg_fd(self, seg: SegId) -> int:
        with self._lock:
            if self._closed:
                raise OSError(errno.EBADF, "pool is closed")
            fd = self._seg_fds.get(seg)
            size = self._seg_size[seg]
        if fd is not None:
            return fd
        own = seg[:2] == (self._sb.epoch, self._sb.nonce)
        path = os.path.join(self.dir, fmt.seg_name(seg))
        new = fmt.open_file(path, os.O_RDWR | os.O_CREAT if own else os.O_RDONLY)
        try:
            if own and os.fstat(new).st_size < size:
                # Preallocated: FUSE and CephFS clip O_DIRECT reads at the size
                # they know.
                os.ftruncate(new, size)
        except OSError:
            os.close(new)
            raise
        with self._lock:
            # Dropped while it was opened: keeping the fd would pin its space.
            gone = self._closed or seg not in self._seg_size
            fd = new if gone else self._seg_fds.setdefault(seg, new)
        if gone or fd != new:
            os.close(new)
        if gone:
            raise OSError(errno.EBADF, "pool is closed or segment dropped")
        return fd

    # ------------------------------------------------------------------
    # Manifest log
    # ------------------------------------------------------------------

    def _commit(self, batch: _Batch) -> None:
        """Publish ``batch`` and every batch waiting: one append and one sync."""
        with self._pending_lock:
            self._pending.append(batch)
        with self._log_lock:
            try:
                self._commit_locked(batch)
            finally:
                if self._closed:  # close() may have timed out waiting for this
                    self._release_ownership()

    def _commit_locked(self, batch: _Batch) -> None:
        if batch.done:
            return
        with self._pending_lock:
            group, self._pending = self._pending, []
        # A store that outlived close() publishes nothing. After a failed
        # append the log is never appended to again (its next block may
        # have landed): each commit first tries to start a new one.
        ok = not self._closed and (self.log_error is None or self._try_rotate())
        if ok:
            try:
                self._append([r for b in group for r in b.recs])
            except OSError as err:
                logger.exception("manifest_fs: log append failed; starting a new log")
                ok = False
                self.log_error = "append failed: %s" % err
                self._try_rotate()
        if ok:
            # Indexed under the log lock, so a rotation never misses them.
            with self._lock:
                for b in group:
                    for khash, skey, e in b.puts:
                        self._index[khash] = (e, skey)
                        self._segs[e.seg].append(khash)
        for b in group:
            b.ok, b.done = ok, True

    def _try_rotate(self) -> bool:
        """Start a new log (caller holds ``_log_lock``); False if that failed.

        Each try rewrites the compacted index, so tries are rate-limited.
        """
        now = time.monotonic()
        if self._superseded or now < self._rotate_after:
            return False
        self._rotate_after = now + ROTATE_RETRY_S
        try:
            self._rotate()
        except OSError as err:
            logger.exception(
                "manifest_fs: log rotation failed; stores fail until one works"
            )
            self.log_error = "rotation failed: %s" % err
            return False
        self.log_error = None
        return True

    def _append(self, recs: list[bytes]) -> None:
        """Append records and sync them; caller holds ``_log_lock``.

        A lost append would leave a hole at which readers stop.
        """
        data = fmt.pack_blocks(recs, self._sb, self._log_next)
        if self._log_next + len(data) // BLOCK > self._log_cap:
            self._rotate()
            data = fmt.pack_blocks(recs, self._sb, self._log_next)
        buf = fmt.aligned_buffer(len(data))
        buf[:] = data
        fmt.pwrite_full(self._log_fd, [buf], self._log_next * BLOCK, len(data))
        os.fdatasync(self._log_fd)
        self._log_next += len(data) // BLOCK

    def _rotate(self) -> None:
        """Write a compacted log (live PUTs, oldest segment first), then name it.

        Caller holds ``_log_lock``.
        """
        recs = [fmt.encode_put(k, e, s) for k, s, e in self.live()]
        self._log_n += 1
        name = fmt.log_name(self._sb.epoch, self._sb.nonce, self._log_n)
        sb = Super(self._sb.seq + 1, self._sb.epoch, self._sb.nonce, name)
        data = fmt.pack_blocks(recs, sb, 0)
        cap = max(4 * LOG_MIN_BLOCKS, 8 * len(data) // BLOCK)
        fd = fmt.open_file(os.path.join(self.dir, name), os.O_RDWR | os.O_CREAT)
        naming = False  # from here a failure may have left super naming it
        try:
            if data:
                buf = fmt.aligned_buffer(len(data))
                buf[:] = data
                fmt.pwrite_full(fd, [buf], 0, len(data))
            os.ftruncate(fd, cap * BLOCK)
            os.fdatasync(fd)
            _fsync_dir(self.dir)  # the name, before super points at it
            fault("rotate.log_written")
            cur = fmt.read_super(self._super_fd)
            if cur is not None and cur.epoch > self._sb.epoch:
                # A later start owns the pool (our lock did not hold): never
                # overwrite its super; this owner stores nothing any more.
                self._superseded = cur.epoch
                raise OSError(errno.ESTALE, "superseded by epoch %d" % cur.epoch)
            naming = True
            fmt.write_super(self._super_fd, sb)
        except BaseException:
            os.close(fd)
            if naming:
                # A restart may follow either log now: keep this one and
                # acknowledge nothing until a later rotation settles it.
                self.log_error = "super write failed; the current log is unknown"
                self._unsettled.append(name)
                self._prune_unsettled()
            else:
                _unlink(os.path.join(self.dir, name))
            raise
        old, old_name = self._log_fd, self._sb.log_name
        self._sb = sb
        self._log_fd, self._log_next, self._log_cap = fd, len(data) // BLOCK, cap
        if old >= 0:
            os.close(old)
        # The other super copy names old_name: a restart that cannot read the
        # new copy replays it, so only the log before it goes.
        if self._prev_log:
            _unlink(os.path.join(self.dir, self._prev_log))
        self._prev_log = old_name
        for n in self._unsettled:  # no super copy names them any more
            _unlink(os.path.join(self.dir, n))
        self._unsettled = []

    # ------------------------------------------------------------------
    # Eviction
    # ------------------------------------------------------------------

    def _prune_unsettled(self) -> None:
        """Keep only the unsettled log ``super`` names now, if it can be read.

        Failed super writes all target the same copy, so at most one of
        their logs is named; if the read fails, all are kept.
        """
        try:
            cur = fmt.read_super(self._super_fd)
        except OSError:
            return
        named = cur.log_name if cur is not None else ""
        for n in self._unsettled:
            if n != named:
                _unlink(os.path.join(self.dir, n))
        self._unsettled = [n for n in self._unsettled if n == named]

    def _evict_one(self, seen: int) -> bool:
        """Make room for a placement that failed when ``seen`` segments had dropped.

        Returns:
            True if a segment dropped since (by another store, or now: the
            oldest one no store is using); False if none can.
        """
        with self._evict_lock:  # one drop at a time
            with self._lock:
                if self._closed or self._superseded:
                    return False  # a later owner may index these segments
                if self.counts["dropped_segments"] != seen:
                    return True  # another store made room: place again first
                busy = {c[0] for c in self._open if c is not None} | set(self._writing)
                victim = next((s for s in self._segs if s not in busy), None)
            if victim is None:
                return False
            self._drop(victim)
            return True

    def _release_ownership(self) -> None:
        """Close the log and super fds once, then let this process reopen the pool.

        Caller holds ``_log_lock`` (or is the constructor).
        """
        if self._released:
            return
        self._released = True
        fds = [self._log_fd, self._super_fd, self._lock_fd]  # the lock last
        self._log_fd = self._super_fd = self._lock_fd = -1
        fmt.close_fds([fd for fd in fds if fd >= 0])
        with _owned_lock:
            _owned.discard(self._real_dir)

    def _drop(self, victim: SegId) -> None:
        """Forget the segment's objects, publish the drop, then unlink the file."""
        gone = []
        with self._lock:
            for k in self._segs.pop(victim, []):
                got = self._index.get(k)
                if got is not None and got[0].seg == victim:
                    del self._index[k]
                    gone.append((got[1], got[0].alloc))
            self._seg_size.pop(victim, None)
            fd = self._seg_fds.pop(victim, None)
            self.counts["dropped_segments"] += 1
        batch = _Batch([fmt.encode_drop(victim)])
        self._commit(batch)
        fault("drop.after_record")
        if fd is not None:
            try:
                os.close(fd)  # before the unlink: no NFS silly rename of our own file
            except OSError:
                logger.exception("manifest_fs: closing a dropped segment failed")
        # Unpublished (closed, log error) or superseded: a later start may
        # index the segment, so the file stays; a restart reclaims it.
        if batch.ok and not self._superseded:
            _unlink(os.path.join(self.dir, fmt.seg_name(victim)))
        if gone and self.on_dropped is not None:
            self.on_dropped([s for s, _ in gone], [n for _, n in gone])
