# SPDX-License-Identifier: Apache-2.0
"""Immutable-segment layout of a posix_dfs pool (plan B).

Objects are appended to segment files that are never rewritten: a byte range
is written once, by the incarnation named in its segment, and space comes back
only by dropping a whole segment (oldest first; objects hit since they were
written are copied forward first). Nothing is reused, so a reader with an old
index reads that object's bytes or gets an error. That removes the grace
period, the reader freshness check, writer fencing and the takeover wait.

Every read is still validated: the header must equal the index entry and the
payload CRC, seeded with the segment, offset and key, must match. The CRC is
what catches bytes the filesystem did not deliver as written (a late or lost
write, a reader-side cache, a stale replica, corruption), so data is never
synced and readers serve an entry as soon as they see it.
"""

# Standard
from __future__ import annotations
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable, Optional
import errno
import fcntl
import logging
import os
import re
import secrets
import struct
import threading

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs import peers as peers_mod
from lmcache_l2_plugins.posix_dfs.format import BLOCK, PoolBusyError
from lmcache_l2_plugins.posix_dfs.peers import PeerSet
from lmcache_l2_plugins.posix_dfs.pool import Clock, acquire_fd, release_fd

logger = logging.getLogger(__name__)

SEG_SUPER_MAGIC = b"DFSSSUP1"
SEG_OBJ_MAGIC = b"DFSSOBJ1"
SEG_LOG_MAGIC = b"DFSG"
_SUPER = struct.Struct("<8sQIQ64s")  # magic, seq, epoch, nonce, log_name
# magic, key_hash, seg (epoch, nonce, n), offset, length, fmt_fp, crc
_HDR = struct.Struct("<8s16sIQIQQQI")
_SEED = struct.Struct("<IQIQ16s")  # seg, offset, key_hash
_BLK = struct.Struct("<4sIQQH")  # magic, epoch, nonce, block_no, nrec
REC_PUT, REC_DROP, REC_DEL = 1, 2, 3
_PUT = struct.Struct("<B16sIQIQQQIH")  # type, khash, seg, off, length, fp, crc, keylen
_DROP = struct.Struct("<BIQI")  # type, seg
_DEL = struct.Struct("<B16s")  # type, khash
LOG_ROTATE_MIN_BLOCKS = 1024
SEG_NAME = re.compile(r"seg\.(\d+)\.([0-9a-f]{16})\.(\d+)")

SegId = tuple[int, int, int]  # (epoch, nonce, n): unique per pool, never reused


def seg_name(seg: SegId) -> str:
    """File name of segment ``seg``."""
    return "seg.%d.%016x.%d" % seg


def log_name(epoch: int, nonce: int, n: int) -> str:
    """File name of a manifest log; the nonce keeps two same-epoch owners apart."""
    return "slog.%d.%016x.%d" % (epoch, nonce, n)


def payload_crc(data: Any, seg: SegId, off: int, khash: bytes) -> int:
    """CRC of a payload seeded with where it lives, so foreign bytes never match."""
    return fmt.crc32(data, fmt.crc32(_SEED.pack(*seg, off, khash)))


@dataclass(frozen=True, slots=True)
class SegEntry:
    """Where one object lives: segment, offset of its header, payload length."""

    seg: SegId
    off: int
    length: int
    fmt_fp: int
    crc: int

    @property
    def alloc(self) -> int:
        """Bytes the object takes in its segment (header and padded payload)."""
        return BLOCK + fmt.round_up(self.length, BLOCK)


@dataclass(frozen=True, slots=True)
class SegSuper:
    """The pool's pointer to its current manifest log."""

    seq: int
    epoch: int
    nonce: int
    log_name: str

    def encode(self) -> bytes:
        """The sealed 4 KiB block of this copy."""
        return fmt.seal(
            _SUPER.pack(
                SEG_SUPER_MAGIC,
                self.seq,
                self.epoch,
                self.nonce,
                self.log_name.encode(),
            )
        )

    @classmethod
    def decode(cls, block: Any) -> Optional["SegSuper"]:
        """One copy; None when torn, unwritten or of another layout."""
        body = fmt.unseal(block)
        if body is None:
            return None
        f = _SUPER.unpack_from(body)
        if f[0] != SEG_SUPER_MAGIC:
            return None
        return cls(f[1], f[2], f[3], f[4].rstrip(b"\0").decode())


def read_seg_super(fd: int) -> Optional[SegSuper]:
    """The newer valid copy of the two, or None."""
    buf = fmt.aligned_buffer(2 * BLOCK)
    n = os.preadv(fd, [buf], 0)
    copies = [
        SegSuper.decode(buf[i * BLOCK : (i + 1) * BLOCK]) for i in range(n // BLOCK)
    ]
    valid = [c for c in copies if c is not None]
    return max(valid, key=lambda c: c.seq) if valid else None


def _write_seg_super(fd: int, sb: SegSuper) -> None:
    buf = fmt.aligned_buffer(BLOCK)
    buf[:] = sb.encode()
    fmt.pwrite_full(fd, [buf], (sb.seq % 2) * BLOCK, BLOCK)
    os.fdatasync(fd)


def encode_header(khash: bytes, e: SegEntry) -> bytes:
    """The sealed 4 KiB header written in front of the payload."""
    return fmt.seal(
        _HDR.pack(SEG_OBJ_MAGIC, khash, *e.seg, e.off, e.length, e.fmt_fp, e.crc)
    )


def header_matches(block: Any, khash: bytes, e: SegEntry) -> bool:
    """Whether a header block is the one written for entry ``e``."""
    body = fmt.unseal(block)
    if body is None:
        return False
    f = _HDR.unpack_from(body)
    return f == (SEG_OBJ_MAGIC, khash, *e.seg, e.off, e.length, e.fmt_fp, e.crc)


def encode_put(khash: bytes, e: SegEntry, skey: str) -> bytes:
    """A PUT record."""
    key = skey.encode()
    return (
        _PUT.pack(REC_PUT, khash, *e.seg, e.off, e.length, e.fmt_fp, e.crc, len(key))
        + key
    )


def encode_drop(seg: SegId) -> bytes:
    """A DROP record: every object of ``seg`` is gone."""
    return _DROP.pack(REC_DROP, *seg)


def encode_del(khash: bytes) -> bytes:
    """A DEL record: the key is gone (its bytes stay until its segment drops)."""
    return _DEL.pack(REC_DEL, khash)


def pack_blocks(records: list[bytes], sb: SegSuper, first_block: int) -> bytes:
    """Sealed log blocks holding ``records``; a record never spans blocks."""
    room = fmt.BLOCK - 4 - _BLK.size
    out: list[bytes] = []
    cur: list[bytes] = []
    used = 0

    def flush() -> None:
        no = first_block + len(out)
        head = _BLK.pack(SEG_LOG_MAGIC, sb.epoch, sb.nonce, no, len(cur))
        out.append(fmt.seal(head + b"".join(cur)))
        cur.clear()

    for rec in records:
        if len(rec) > room:
            raise ValueError("record too large for one block: %d" % len(rec))
        if used + len(rec) > room:
            flush()
            used = 0
        cur.append(rec)
        used += len(rec)
    if cur:
        flush()
    return b"".join(out)


def parse_block(block: Any, sb: SegSuper, block_no: int) -> Optional[list[tuple]]:
    """Records of one log block as tuples; None at the end of the log.

    Raises:
        ValueError: The block is valid but malformed.
    """
    body = fmt.unseal(block)
    if body is None:
        return None
    magic, epoch, nonce, no, nrec = _BLK.unpack_from(body)
    if (magic, epoch, nonce, no) != (SEG_LOG_MAGIC, sb.epoch, sb.nonce, block_no):
        return None
    out: list[tuple] = []
    pos = _BLK.size
    try:
        for _ in range(nrec):
            kind = body[pos]
            if kind == REC_PUT:
                f = _PUT.unpack_from(body, pos)
                pos += _PUT.size
                key = bytes(body[pos : pos + f[9]]).decode()
                pos += f[9]
                e = SegEntry((f[2], f[3], f[4]), f[5], f[6], f[7], f[8])
                out.append((REC_PUT, bytes(f[1]), e, key))
            elif kind == REC_DROP:
                f = _DROP.unpack_from(body, pos)
                pos += _DROP.size
                out.append((REC_DROP, (f[1], f[2], f[3])))
            elif kind == REC_DEL:
                f = _DEL.unpack_from(body, pos)
                pos += _DEL.size
                out.append((REC_DEL, bytes(f[1])))
            else:
                raise ValueError("unknown record type %d" % kind)
    except (struct.error, IndexError) as err:
        raise ValueError("malformed log block %d: %s" % (block_no, err)) from err
    return out


def read_log(fd: int, sb: SegSuper, first: int) -> tuple[list[tuple], int]:
    """Records from block ``first`` to the end of the log, and the next block."""
    blocks, nxt, _ = fmt.read_blocks(
        fd, first, 1 << 40, lambda b, n: parse_block(b, sb, n)
    )
    return [r for blk in blocks for r in blk], nxt


def _write_object(fd: int, khash: bytes, e: SegEntry, src: memoryview) -> None:
    hdr = fmt.aligned_buffer(BLOCK)
    hdr[:] = encode_header(khash, e)
    prefix = e.length // BLOCK * BLOCK
    iov: list[Any] = [hdr]
    if prefix:
        iov.append(src[:prefix])
    if e.length > prefix:
        tail = fmt.aligned_buffer(BLOCK)
        tail[: e.length - prefix] = src[prefix:]
        iov.append(tail)
    fmt.pwrite_full(fd, iov, e.off, e.alloc)


def read_object(
    fd: int, khash: bytes, e: SegEntry, dst: memoryview, fmt_fp: int
) -> Optional[str]:
    """Read and validate one object into ``dst``.

    Returns:
        None on success, else the miss reason: ``length``, ``fmt``, ``short``,
        ``header``, ``crc``, ``einval`` or ``errno``.
    """
    if dst.nbytes != e.length:
        return "length"
    if fmt_fp != e.fmt_fp:
        return "fmt"
    hdr = fmt.aligned_buffer(BLOCK)
    prefix = e.length // BLOCK * BLOCK
    iov: list[Any] = [hdr]
    if prefix:
        iov.append(dst[:prefix])
    tail = None
    if e.length > prefix:
        tail = fmt.aligned_buffer(BLOCK)
        iov.append(tail)
    try:
        n = os.preadv(fd, iov, e.off)
    except OSError as err:
        return "einval" if err.errno == errno.EINVAL else "errno"
    if n != e.alloc:
        return "short"
    if not header_matches(hdr, khash, e):
        return "header"
    crc = fmt.crc32(dst[:prefix], fmt.crc32(_SEED.pack(*e.seg, e.off, khash)))
    if tail is not None:
        crc = fmt.crc32(memoryview(tail)[: e.length - prefix], crc)
    if crc != e.crc:
        return "crc"
    if tail is not None:
        dst[prefix:] = memoryview(tail)[: e.length - prefix]
    return None


class _Batch:
    def __init__(self, recs: list[bytes]) -> None:
        self.recs = recs
        self.done = False
        self.ok = False


class SegmentPool:
    """The owner's side: append, publish, drop whole segments.

    Thread safety: every public method may be called from any thread.
    """

    def __init__(
        self,
        root: str,
        pool_id: str,
        capacity_bytes: int,
        segment_bytes: int = 1 << 30,
        streams: int = 4,
        watermark: float = 0.9,
        clock: Optional[Clock] = None,
    ) -> None:
        """Open or create the pool and replay its newest manifest.

        Args:
            root: Namespace directory.
            pool_id: This server's pool.
            capacity_bytes: Bytes of segments kept; the oldest go beyond it.
            segment_bytes: Size of one segment file.
            streams: Segments open for appends at once; objects go round-robin,
                so concurrent stores write different files (a server may
                serialize writes to one file).
            watermark: Drop segments once used bytes exceed this fraction.
            clock: Clock source; tests pass a fake.

        Raises:
            ValueError: The capacity holds fewer than two segments.
            PoolBusyError: Another live owner holds the pool's lock.
            OSError: O_DIRECT does not work or an I/O failed.
        """
        if segment_bytes % BLOCK or capacity_bytes < (streams + 1) * segment_bytes:
            raise ValueError("capacity must hold at least streams + 1 segments")
        self.root, self.pool_id = root, pool_id
        self.dir = os.path.join(root, "pools", pool_id)
        self.capacity_bytes = capacity_bytes
        self.segment_bytes = segment_bytes
        self.watermark = watermark
        self.clock = clock or Clock()
        self.max_object_bytes = segment_bytes
        # The adapter's close and health checks read lease_s; nothing here
        # depends on a lease (no fencing, no takeover wait).
        self.lease_s = 90.0
        self.recovering = False
        self.fenced: Optional[str] = None
        self.on_recovered: Optional[Callable[[], None]] = None
        self.on_dropped: Optional[Callable[[list[str], list[int]], None]] = None
        self._lock = threading.Lock()  # index, segments, allocation, fds
        self._log_lock = threading.Lock()  # appends, rotation
        self._pending_lock = threading.Lock()
        self._evict_lock = threading.Lock()
        self._pending: list[_Batch] = []
        self._index: dict[bytes, tuple[SegEntry, str]] = {}
        self._segs: OrderedDict[SegId, list[bytes]] = OrderedDict()
        self._seg_fds: dict[SegId, int] = {}
        self._hot: set[bytes] = set()
        self._pins: dict[bytes, int] = {}
        # Open segments for appends: slot -> [segment, next offset] or None.
        self._open_segs: list[Optional[list]] = [None] * streams
        self._rr = 0
        self._seg_n = 0
        self._closed = False
        self.counts = {"dropped_segments": 0, "copied_forward": 0, "sealed": 0}
        os.makedirs(self.dir, exist_ok=True)
        self._super_fd = acquire_fd(os.path.join(self.dir, "super"), create=True)
        try:
            self._open()
        except BaseException:
            release_fd(os.path.join(self.dir, "super"))
            raise

    # -- public -------------------------------------------------------

    @property
    def epoch(self) -> int:
        """This incarnation's epoch."""
        return self._sb.epoch

    def store(
        self, items: list[tuple[bytes, str, memoryview, int]]
    ) -> tuple[list[tuple[int, SegEntry]], bool]:
        """Write a batch, then publish it with one synced append (group commit).

        Returns:
            ``(stored, ok)``: the stored indices and entries; ``ok`` is False
            when a write or the publish failed (those objects are not stored).
        """
        for _, _, src, _ in items:
            if BLOCK + fmt.round_up(src.nbytes, BLOCK) > self.max_object_bytes:
                raise ValueError("object of %d bytes exceeds the segment" % src.nbytes)
        placed: list[tuple[int, bytes, str, SegEntry, memoryview]] = []
        with self._lock:
            if self._closed or self.fenced:
                return [], False
            for i, (khash, skey, src, _fp) in enumerate(items):
                if khash in self._index:
                    continue
                placed.append((i, khash, skey, self._place(src.nbytes, _fp), src))
        written = []
        ok = True
        for i, khash, skey, e, src in placed:
            # The CRC of where the object lands: computed outside the lock.
            e = SegEntry(
                e.seg, e.off, e.length, e.fmt_fp, payload_crc(src, e.seg, e.off, khash)
            )
            try:
                _write_object(self._seg_fd(e.seg), khash, e, src)
            except OSError:
                logger.exception("posix_dfs segment write failed; sealing it")
                self._seal(e.seg)  # a failed range is never written again
                ok = False
                continue
            written.append((i, khash, skey, e))
        batch = _Batch([encode_put(k, e, s) for _, k, s, e in written])
        if written:
            self._commit(batch)
        stored: list[tuple[int, SegEntry]] = []
        if batch.ok:
            with self._lock:
                for i, khash, skey, e in written:
                    self._index[khash] = (e, skey)
                    self._segs[e.seg].append(khash)
                    stored.append((i, e))
        self._maybe_evict()
        return stored, ok and (batch.ok or not written)

    def lookup(self, khash: bytes, pin: bool = False) -> Optional[SegEntry]:
        """The entry of an own key; ``pin`` copies it forward across a drop."""
        with self._lock:
            got = self._index.get(khash)
            if got is not None and pin:
                self._pins[khash] = self._pins.get(khash, 0) + 1
            return got[0] if got else None

    def unpin(self, khash: bytes) -> None:
        """Release one ``lookup(pin=True)``."""
        with self._lock:
            n = self._pins.get(khash, 0) - 1
            if n > 0:
                self._pins[khash] = n
            else:
                self._pins.pop(khash, None)

    def read(
        self, khash: bytes, e: SegEntry, dst: memoryview, fmt_fp: int, t0: float
    ) -> Optional[str]:
        """Read an own object; a hit is copied forward when its segment drops."""
        try:
            fd = self._seg_fd(e.seg)
        except OSError:
            return "errno"
        reason = read_object(fd, khash, e, dst, fmt_fp)
        if reason is None:
            with self._lock:
                self._hot.add(khash)
        return reason

    def delete(self, khashes: list[bytes]) -> list[tuple[bytes, SegEntry, str]]:
        """Forget keys now; their space comes back when their segment drops."""
        gone = []
        with self._lock:
            for k in khashes:
                got = self._index.pop(k, None)
                if got is not None:
                    gone.append((k, got[0], got[1]))
        if gone:
            self._commit(_Batch([encode_del(k) for k, _, _ in gone]))
        return gone

    def live(self) -> list[tuple[bytes, str, SegEntry]]:
        """Every indexed object."""
        with self._lock:
            return [(k, s, e) for k, (e, s) in self._index.items()]

    def fence(self, why: str) -> None:
        """Stop storing (reads go on: validation keeps them right)."""
        self.fenced = self.fenced or why

    def status(self) -> dict:
        """Pool metrics for ``report_status``."""
        with self._lock:
            return {
                "fenced": self.fenced,
                "recovering": False,
                "heartbeat_age_s": 0.0,
                "objects": len(self._index),
                "segments": len(self._segs),
                "used_bytes": len(self._segs) * self.segment_bytes,
                **self.counts,
            }

    def close(self, drain_s: Optional[float] = None) -> None:
        """Stop storing and release fds and the lock; no clean-close mark is needed."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            fds, self._seg_fds = list(self._seg_fds.values()), {}
        with self._log_lock:
            for fd in fds + [self._log_fd]:
                os.close(fd)
            self._log_fd = -1
        release_fd(os.path.join(self.dir, "super"))

    # -- internals ----------------------------------------------------

    def _open(self) -> None:
        try:
            fcntl.lockf(self._super_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as err:
            if err.errno in (errno.EAGAIN, errno.EACCES):
                raise PoolBusyError("%s is owned by a live server" % self.dir) from err
            # Liveness only: two owners waste space and misses, never mix bytes.
            logger.warning("posix_dfs segment: no lock on %s (%s)", self.dir, err)
        fmt.probe_direct(self._super_fd, 2 * BLOCK)
        prev = read_seg_super(self._super_fd)
        nonce = secrets.randbits(63)
        self._sb = SegSuper(
            prev.seq if prev else 0, (prev.epoch if prev else 0) + 1, nonce, ""
        )
        if prev is not None and prev.log_name:
            self._replay(prev)
        self._log_fd, self._log_n = -1, -1
        with self._log_lock:
            self._rotate()
        for n in os.listdir(self.dir):
            if n.startswith("slog.") and n != self._sb.log_name:
                os.unlink(os.path.join(self.dir, n))  # its readers see no more appends
        if self.on_recovered is not None:
            self.on_recovered()

    def _replay(self, prev: SegSuper) -> None:
        try:
            fd = fmt.open_file(os.path.join(self.dir, prev.log_name), os.O_RDONLY)
        except FileNotFoundError:
            return
        try:
            recs, _ = read_log(fd, prev, 0)
        finally:
            os.close(fd)
        present = {n for n in os.listdir(self.dir) if SEG_NAME.fullmatch(n)}
        for rec in recs:
            if rec[0] == REC_PUT:
                _, khash, e, skey = rec
                if seg_name(e.seg) in present:
                    self._index[khash] = (e, skey)
                    self._segs.setdefault(e.seg, []).append(khash)
            elif rec[0] == REC_DROP:
                for k in self._segs.pop(rec[1], []):
                    got = self._index.get(k)
                    if got is not None and got[0].seg == rec[1]:
                        del self._index[k]
            elif rec[0] == REC_DEL:
                self._index.pop(rec[1], None)
        # Segments the log no longer names: earlier incarnations' leftovers (or a
        # concurrent owner's, which then only misses).
        named = {seg_name(s) for s in self._segs}
        for n in present - named:
            os.unlink(os.path.join(self.dir, n))

    def _place(self, length: int, fp: int) -> SegEntry:
        size = BLOCK + fmt.round_up(length, BLOCK)
        slot = self._rr % len(self._open_segs)
        self._rr += 1
        cur = self._open_segs[slot]
        if cur is None or cur[1] + size > self.segment_bytes:
            self._seg_n += 1
            cur = self._open_segs[slot] = [
                (self._sb.epoch, self._sb.nonce, self._seg_n),
                0,
            ]
            self._segs[cur[0]] = []
        e = SegEntry(cur[0], cur[1], length, fp, 0)
        cur[1] += size
        return e

    def _seal(self, seg: SegId) -> None:
        with self._lock:
            for i, cur in enumerate(self._open_segs):
                if cur is not None and cur[0] == seg:
                    self._open_segs[i] = None
                    self.counts["sealed"] += 1

    def _seg_fd(self, seg: SegId) -> int:
        with self._lock:
            fd = self._seg_fds.get(seg)
        if fd is not None:
            return fd
        own = seg[:2] == (self._sb.epoch, self._sb.nonce)
        path = os.path.join(self.dir, seg_name(seg))
        new = fmt.open_file(path, os.O_RDWR | os.O_CREAT if own else os.O_RDONLY)
        if own and os.fstat(new).st_size < self.segment_bytes:
            # Preallocated: FUSE and CephFS clip O_DIRECT reads at the size they know.
            os.ftruncate(new, self.segment_bytes)
        with self._lock:
            fd = self._seg_fds.setdefault(seg, new)
        if fd != new:
            os.close(new)
        return fd

    def _commit(self, batch: _Batch) -> None:
        """Publish ``batch`` with the others waiting: one append and one sync."""
        with self._pending_lock:
            self._pending.append(batch)
        with self._log_lock:
            if batch.done:
                return
            with self._pending_lock:
                group, self._pending = self._pending, []
            try:
                self._append([r for b in group for r in b.recs])
                ok = True
            except OSError:
                logger.exception("posix_dfs segment log append failed")
                ok = False
                try:
                    self._rotate()  # a new log: no block number is ever written twice
                except OSError:
                    logger.exception("posix_dfs segment log rotation failed")
                    self.fence("manifest log not writable")
            for b in group:
                b.ok, b.done = ok, True

    def _append(self, recs: list[bytes]) -> None:
        """Append records and sync them; caller holds ``_log_lock``."""
        data = pack_blocks(recs, self._sb, self._log_next)
        if self._log_next + len(data) // BLOCK > self._log_cap:
            self._rotate()
            data = pack_blocks(recs, self._sb, self._log_next)
        buf = fmt.aligned_buffer(len(data))
        buf[:] = data
        fmt.pwrite_full(self._log_fd, [buf], self._log_next * BLOCK, len(data))
        os.fdatasync(self._log_fd)  # a lost append would stall readers at a hole
        self._log_next += len(data) // BLOCK
        live_blocks = -(-len(self._index) * (_PUT.size + 80) // BLOCK)
        if self._log_next > max(LOG_ROTATE_MIN_BLOCKS, 4 * live_blocks):
            self._rotate()

    def _rotate(self) -> None:
        """Write a compacted log (live PUTs in segment order), then name it in super.

        Caller holds ``_log_lock``.
        """
        with self._lock:
            recs = [
                encode_put(k, self._index[k][0], self._index[k][1])
                for seg, keys in self._segs.items()
                for k in keys
                if k in self._index and self._index[k][0].seg == seg
            ]
        self._log_n += 1
        name = log_name(self._sb.epoch, self._sb.nonce, self._log_n)
        sb = SegSuper(self._sb.seq + 1, self._sb.epoch, self._sb.nonce, name)
        data = pack_blocks(recs, sb, 0)
        cap = max(LOG_ROTATE_MIN_BLOCKS * 4, 8 * len(data) // BLOCK)
        fd = fmt.open_file(os.path.join(self.dir, name), os.O_RDWR | os.O_CREAT)
        try:
            if data:
                buf = fmt.aligned_buffer(len(data))
                buf[:] = data
                fmt.pwrite_full(fd, [buf], 0, len(data))
            os.ftruncate(fd, cap * BLOCK)
            os.fdatasync(fd)
            _write_seg_super(self._super_fd, sb)
        except BaseException:
            os.close(fd)
            raise
        old, old_name = self._log_fd, self._sb.log_name
        self._sb = sb
        self._log_fd, self._log_next, self._log_cap = fd, len(data) // BLOCK, cap
        if old >= 0:
            os.close(old)
            os.unlink(os.path.join(self.dir, old_name))

    def _maybe_evict(self) -> None:
        if not self._evict_lock.acquire(blocking=False):
            return
        try:
            while True:
                with self._lock:
                    used = len(self._segs) * self.segment_bytes
                    if used <= self.watermark * self.capacity_bytes:
                        return
                    victim = next(iter(self._segs))
                    if any(c is not None and c[0] == victim for c in self._open_segs):
                        return
                    keys = [
                        k
                        for k in self._segs[victim]
                        if k in self._index and self._index[k][0].seg == victim
                    ]
                    again = [k for k in keys if k in self._hot or k in self._pins]
                self._drop(victim, keys, again)
        finally:
            self._evict_lock.release()

    def _drop(self, victim: SegId, keys: list[bytes], again: list[bytes]) -> None:
        """Copy hit objects forward (validated), publish the drop, unlink."""
        copied = set()
        for k in again:
            with self._lock:
                got = self._index.get(k)
            if got is None:
                continue
            e, skey = got
            buf = fmt.aligned_buffer(fmt.round_up(e.length, BLOCK))
            dst = memoryview(buf)[: e.length]
            if read_object(self._seg_fd(victim), k, e, dst, e.fmt_fp) is not None:
                continue  # never launder a bad copy under a fresh header
            with self._lock:
                del self._index[k]  # store() skips indexed keys
            stored, _ = self.store([(k, skey, dst, e.fmt_fp)])
            if stored:
                copied.add(k)
            else:
                with self._lock:
                    self._index.setdefault(k, (e, skey))
        gone: list[tuple[str, int]] = []
        with self._lock:
            for k in keys:
                got = self._index.get(k)
                if k not in copied and got is not None and got[0].seg == victim:
                    del self._index[k]
                    gone.append((got[1], got[0].alloc))
                self._hot.discard(k)
            self._segs.pop(victim, None)
            fd = self._seg_fds.pop(victim, None)
        self._commit(_Batch([encode_drop(victim)]))
        if fd is not None:
            os.close(fd)  # before the unlink: no NFS silly rename of our own file
        try:
            os.unlink(os.path.join(self.dir, seg_name(victim)))
        except FileNotFoundError:
            pass
        self.counts["dropped_segments"] += 1
        self.counts["copied_forward"] += len(copied)
        if gone and self.on_dropped is not None:
            self.on_dropped([s for s, _ in gone], [n for _, n in gone])


class _SegTable:
    """A peer's index: ``key_hash -> entry``, and the keys of each segment."""

    def __init__(self) -> None:
        self.index: dict[bytes, SegEntry] = {}
        self.by_seg: dict[SegId, set[bytes]] = {}

    def apply(self, recs: list[tuple]) -> list[SegId]:
        """Apply records; returns the segments dropped."""
        dropped = []
        for rec in recs:
            if rec[0] == REC_PUT:
                _, khash, e, _ = rec
                self.index[khash] = e
                self.by_seg.setdefault(e.seg, set()).add(khash)
            elif rec[0] == REC_DROP:
                dropped.append(rec[1])
                for k in self.by_seg.pop(rec[1], set()):
                    got = self.index.get(k)
                    if got is not None and got.seg == rec[1]:
                        del self.index[k]
            elif rec[0] == REC_DEL:
                self.index.pop(rec[1], None)
        return dropped

    def get(self, khash: bytes) -> Optional[SegEntry]:
        return self.index.get(khash)


class SegmentPeers(PeerSet):
    """Readers of the namespace's segment pools.

    Reuses PeerSet's discovery, per-peer refresh threads and stuck-read caps;
    replaces what a refresh and a read do. A refresh reads the peer's super
    (log name) and the new log blocks. There is no freshness check: an entry
    names bytes that are never rewritten, so an old entry reads them or fails.
    """

    def lookup(self, khash: bytes) -> bool:
        """Whether a peer lists ``khash``: a hint, nothing is pinned."""
        for peer in self._snapshot():
            with peer.lock:
                if isinstance(peer.table, _SegTable) and khash in peer.table.index:
                    return True
        return False

    def read(self, khash: bytes, dst: memoryview, fmt_fp: int) -> Optional[str]:
        """Read a peer object; None on success, else the miss reason."""
        busy = False
        reason = "absent"
        for peer in self._snapshot():
            with peer.lock:
                e = peer.table.get(khash) if isinstance(peer.table, _SegTable) else None
            if e is None:
                continue
            t_read = self._enter_read(peer)
            if t_read is None:
                busy = True
                continue
            try:
                try:
                    fd = self._seg_data_fd(peer, e.seg)
                except OSError:
                    reason = "errno"  # dropped meanwhile; its DROP is on the way
                    continue
                reason = read_object(fd, khash, e, dst, fmt_fp)
            finally:
                self._exit_read(peer, t_read)
            if reason is None:
                return None
        return "busy" if busy else reason

    def _refresh(self, peer: peers_mod._Peer) -> None:  # noqa: SLF001
        if peer.failed:
            return
        try:
            if peer.super_fd < 0:
                peer.super_fd = acquire_fd(os.path.join(peer.dir, "super"), write=False)
            sb = read_seg_super(peer.super_fd)
            if sb is None or not sb.log_name:
                return
            if not isinstance(peer.table, _SegTable) or sb.log_name != peer.log_name:
                self._seg_rebuild(peer, sb)
                return
            recs, nxt = read_log(peer.log_fd, sb, peer.next_block)
            with peer.lock:
                gone = peer.table.apply(recs)
                fds = [peer.data_fds.pop(s) for s in gone if s in peer.data_fds]
            for fd in fds:
                os.close(fd)  # unlinked segments hold space while open
            peer.next_block = nxt
            peer.last_error = ""
        except OSError as err:
            if err.errno in peers_mod.REOPEN_ERRNOS:
                self._close_peer(peer)
            if str(err) != peer.last_error:
                peer.last_error = str(err)
                logger.exception("posix_dfs: refresh of %s failed", peer.pool_id)
        except ValueError as err:
            self._fail(peer, str(err))

    def _seg_rebuild(self, peer: peers_mod._Peer, sb: SegSuper) -> None:  # noqa: SLF001
        try:
            fd = fmt.open_file(os.path.join(peer.dir, sb.log_name), os.O_RDONLY)
        except OSError:
            return  # rotated meanwhile: the next refresh reads the new name
        try:
            recs, nxt = read_log(fd, sb, 0)
        except BaseException:
            os.close(fd)
            raise
        table = _SegTable()
        table.apply(recs)
        with peer.lock:
            peer.table = table
            stale = [s for s in peer.data_fds if s not in table.by_seg]
            fds = [peer.data_fds.pop(s) for s in stale]
        for f in fds:
            os.close(f)
        if peer.log_fd >= 0:
            os.close(peer.log_fd)
        peer.log_fd, peer.log_name, peer.next_block = fd, sb.log_name, nxt

    def _seg_data_fd(self, peer: peers_mod._Peer, seg: SegId) -> int:  # noqa: SLF001
        with peer.lock:
            fd = peer.data_fds.get(seg)
        if fd is not None:
            return fd
        new = fmt.open_file(os.path.join(peer.dir, seg_name(seg)), os.O_RDONLY)
        with peer.lock:
            fd = peer.data_fds.setdefault(seg, new)
        if fd != new:
            os.close(new)
        return fd
