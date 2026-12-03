# SPDX-License-Identifier: Apache-2.0
"""One kvlog device: its segments, batched object I/O and a read-first queue.

The device never copies live data. Space comes back only when the adapter
reclaims a whole segment, so the device sees a circular, sequential write
stream. Segment bookkeeping is guarded by ``lock``; object bookkeeping
(which identities live in a segment) belongs to the adapter.

Objects that the adapter places on the same device together form a *run*:
they get contiguous space and go out in one ``pwritev``, and a run of
contiguous objects comes back in one ``preadv``. Per-object Python work,
not the device, limits small objects, so this is where throughput comes from.

A torn write must never become a valid object after a crash. Every header
records the payload's xxh3 hash, and the adapter checks it the first time it
loads a recovered object, so no assumption about where torn writes can sit,
or about the device cache, is needed.
"""

# Future
from __future__ import annotations

# Standard
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Optional
import ctypes
import mmap
import os
import stat
import threading
import time
import uuid

# Third Party
from lmcache.v1.common.logging import init_logger

# First Party
from lmcache_l2_plugins.kvlog.format import (
    DATA_START,
    IDENT_SLICE,
    LENGTH_SLICE,
    OBJECT_HEADER_BYTES,
    READ_ALIGN,
    SEGMENT_HEADER_BYTES,
    SUPERBLOCK_BYTES,
    SUPERBLOCK_OFFSETS,
    TOMBSTONE_BYTES,
    ObjectHeader,
    Superblock,
    decode_segment_header,
    encode_segment_header,
    finish_header,
    finish_tombstone,
    object_span,
    payload_hash,
    record_span,
    round_up,
    tombstone_template,
)

logger = init_logger(__name__)

FREE = 0
OPEN = 1
SEALED = 2
# A run never exceeds these, keeping iovec counts under IOV_MAX.
MAX_RUN_OBJECTS = 256
MAX_RUN_BYTES = 64 << 20
# Clean-shutdown marker in the unused area after the two superblocks.
# Present means the last close completed, so scan can stop at the first
# stale record instead of resyncing through the rest of a reused segment.
CLEAN_MAGIC = b"KVLOGCLEAN"
CLEAN_OFFSET = 2 * SUPERBLOCK_BYTES
CLEAN_BYTES = 4096


@dataclass
class Segment:
    state: int = FREE
    epoch: int = 0
    write_off: int = SEGMENT_HEADER_BYTES
    pending_writes: int = 0
    objects: set[bytes] = field(default_factory=set)
    # Tombstones in this segment. A segment that holds them is reclaimed
    # only when no record older than its delete seq exists elsewhere.
    deletes: int = 0
    min_seq: int = 0
    max_seq: int = 0
    delete_seq_max: int = 0


@dataclass
class IoOp:
    """A queued run read or write; ``run`` does the I/O on a worker.

    ``run`` returns one bool per object and whether the device itself
    failed (an exception or a short transfer), or ``None`` when no I/O was
    attempted (a full device). Only a real I/O error counts toward failing
    the device, and it must not reset the error streak either.
    ``done`` receives the per-object list (all ``False`` if the op raised or
    the device closed).
    """

    nbytes: int
    count: int
    run: Callable[[], tuple[list[bool], Optional[bool]]]
    done: Callable[[list[bool]], None]
    t_enqueue: float = 0.0


@dataclass(slots=True)
class RunItem:
    """One object of a run.

    ``template`` (writes) is the header body from ``header_template``;
    ``verify`` (reads) asks for a payload hash check.
    """

    payload: memoryview
    length: int
    ptr: int
    ident: bytes = b""
    template: bytes = b""
    verify: bool = False
    main: int = -1
    tail: int = -1


class _AlignedBuffers(threading.local):
    """Per-thread page-aligned scratch buffers that only grow."""

    def __init__(self) -> None:
        self.bufs: dict[str, mmap.mmap] = {}

    def view(self, use: str, size: int) -> memoryview:
        buf = self.bufs.get(use)
        if buf is None or len(buf) < size:
            buf = mmap.mmap(-1, round_up(max(size, 1), 1 << 20))
            self.bufs[use] = buf
        return memoryview(buf)[:size]


_scratch = _AlignedBuffers()


def buffer_address(obj) -> int:
    """Return the address of a MemoryObj's payload, or 1 if unknown."""
    ptr = getattr(obj, "data_ptr", None)
    if isinstance(ptr, int):
        return ptr
    try:
        return ctypes.addressof(ctypes.c_char.from_buffer(obj.byte_array))
    except (TypeError, AttributeError):
        return 1


def check_block_device(path: str) -> bool:
    """Refuse block devices that are partitioned or used by another layer.

    Returns whether ``path`` is a block device (``False`` for a file).
    """
    if not stat.S_ISBLK(os.stat(path).st_mode):
        return False
    name = os.path.basename(os.path.realpath(path))
    sysdir = f"/sys/class/block/{name}"
    if os.path.exists(f"{sysdir}/partition"):
        raise ValueError(f"{path} is a partition; give kvlog a whole device")
    parts = [p for p in os.listdir(sysdir) if p.startswith(name)]
    if parts:
        raise ValueError(
            f"{path} has partitions ({', '.join(sorted(parts))}); wipe its "
            "partition table first if its contents can be destroyed"
        )
    holders = os.listdir(f"{sysdir}/holders")
    if holders:
        raise ValueError(f"{path} is in use by {', '.join(holders)}")
    return True


class DeviceLog:
    """Append-only segment log on one block device or file."""

    def __init__(
        self,
        slot: int,
        path: str,
        *,
        pool_name: str,
        capacity_bytes: int,
        segment_bytes: int,
        align: int,
        use_odirect: bool,
        format_if_empty: bool,
        io_threads: int,
        max_inflight_bytes: int,
        write_age_ms: int = 50,
        verify_on_read: bool = False,
    ) -> None:
        self.slot = slot
        self.path = path
        self.align = align
        self.segment_bytes = segment_bytes
        self.verify_on_read = verify_on_read
        is_block = check_block_device(path)
        flags = os.O_RDWR | (os.O_DIRECT if use_odirect else 0)
        if is_block:
            # Exclusive open fails while a filesystem, md or another kvlog
            # holds the device.
            flags |= os.O_EXCL
        self.fd = os.open(path, flags)
        try:
            size = os.lseek(self.fd, 0, os.SEEK_END)
            if capacity_bytes:
                size = min(size, capacity_bytes) if size else capacity_bytes
            self.superblock = self._load_or_format(pool_name, size, format_if_empty)
        except BaseException:
            os.close(self.fd)
            raise
        # Read whether the last close was clean, then mark this session
        # dirty. A crash leaves the dirty marker behind for the next scan.
        self._clean = self._read_clean_marker()
        self._mark_dirty()
        self.device_uuid = self.superblock.device_uuid
        self.num_segments = self.superblock.num_segments
        # A torn record can hide the next one by at most one object span.
        # Bound the resync so stale data after the last record costs time
        # proportional to this limit, not to the whole segment.
        self._resync_limit = min(segment_bytes, 128 << 20)
        self.segments = [Segment() for _ in range(self.num_segments)]
        self.free: deque[int] = deque(range(self.num_segments))
        self.open_seg: Optional[int] = None
        self.lock = threading.Lock()
        self._open_lock = threading.Lock()
        self.failed = False
        self.consecutive_errors = 0
        self.bytes_written = 0
        self.bytes_read = 0
        self.scan_resyncs = 0
        self.scan_skipped_bytes = 0
        # Invalidation failures are counted separately: an interleaved
        # successful I/O must not erase a persistent bad segment.
        self.release_failures = 0

        self._cv = threading.Condition()
        self._reads: deque[IoOp] = deque()
        self._writes: deque[IoOp] = deque()
        # Reads and writes get independent in-flight budgets: a long write
        # stream must not block reads, and a read stream must not starve
        # writes for more than write_age_ms.
        self._read_cap = max_inflight_bytes
        self._write_cap = max_inflight_bytes
        self._write_age_s = write_age_ms / 1000
        self._inflight_read_bytes = 0
        self._inflight_read_ops = 0
        self._inflight_write_bytes = 0
        self._inflight_write_ops = 0
        self._read_owed = False
        self._stopping = False
        self._threads = [
            threading.Thread(
                target=self._worker, name=f"kvlog-dev{slot}-{i}", daemon=True
            )
            for i in range(io_threads)
        ]
        for t in self._threads:
            t.start()

    # ------------------------------------------------------------------
    # Superblock and recovery
    # ------------------------------------------------------------------

    def _load_or_format(
        self, pool_name: str, size: int, format_if_empty: bool
    ) -> Superblock:
        buf = _scratch.view("superblock", SUPERBLOCK_BYTES)
        for off in SUPERBLOCK_OFFSETS:
            if os.preadv(self.fd, [buf], off) != SUPERBLOCK_BYTES:
                continue
            sb = Superblock.decode(bytes(buf))
            if sb is None:
                continue
            if sb.pool_name != pool_name:
                raise ValueError(
                    f"{self.path} belongs to kvlog pool {sb.pool_name!r}, "
                    f"not {pool_name!r}"
                )
            if sb.segment_bytes != self.segment_bytes or sb.align != self.align:
                raise ValueError(f"{self.path} was formatted with a different geometry")
            end = DATA_START + sb.num_segments * sb.segment_bytes
            if end > size:
                raise ValueError(
                    f"{self.path} was formatted for {end} bytes, more than the "
                    f"{size} bytes allowed now (device size or capacity_bytes)"
                )
            return sb
        if not format_if_empty:
            raise ValueError(
                f"{self.path} has no kvlog superblock; set format_if_empty "
                "to format it (this destroys its contents)"
            )
        num_segments = (size - DATA_START) // self.segment_bytes
        if num_segments < 2:
            raise ValueError(f"{self.path} is too small for two segments")
        sb = Superblock(
            pool_name=pool_name,
            device_uuid=uuid.uuid4().bytes,
            segment_bytes=self.segment_bytes,
            num_segments=num_segments,
            align=self.align,
        )
        buf[:] = sb.encode()
        for off in SUPERBLOCK_OFFSETS:
            if os.pwritev(self.fd, [buf], off) != SUPERBLOCK_BYTES:
                raise OSError(f"short superblock write on {self.path}")
        os.fsync(self.fd)
        logger.info(
            "kvlog formatted %s: %d segments of %d MiB",
            self.path,
            num_segments,
            self.segment_bytes >> 20,
        )
        return sb

    def segment_offset(self, seg: int) -> int:
        return DATA_START + seg * self.segment_bytes

    def _read_clean_marker(self) -> bool:
        buf = _scratch.view("clean", CLEAN_BYTES)
        try:
            n = os.preadv(self.fd, [buf], CLEAN_OFFSET)
        except OSError:
            return False
        return n >= len(CLEAN_MAGIC) and bytes(buf[: len(CLEAN_MAGIC)]) == CLEAN_MAGIC

    def _mark_dirty(self) -> None:
        buf = _scratch.view("clean", CLEAN_BYTES)
        buf[: len(CLEAN_MAGIC)] = b"\0" * len(CLEAN_MAGIC)
        try:
            os.pwritev(self.fd, [buf], CLEAN_OFFSET)
        except OSError as e:
            logger.warning(
                "kvlog: cannot clear the clean marker on %s: %s", self.path, e
            )

    def _mark_clean(self) -> None:
        buf = _scratch.view("clean", CLEAN_BYTES)
        buf[: len(CLEAN_MAGIC)] = CLEAN_MAGIC
        try:
            os.pwritev(self.fd, [buf], CLEAN_OFFSET)
            os.fsync(self.fd)
        except OSError as e:
            logger.warning(
                "kvlog: cannot write the clean marker on %s: %s", self.path, e
            )

    def scan(self) -> tuple[int, list[tuple[int, int, list[tuple[int, ObjectHeader]]]]]:
        """Read every segment; return ``(max clock, [(seg, epoch, records)])``.

        Records are objects and tombstones. A record is trusted only when
        its checksum holds and its epoch equals the segment's. A torn header
        is skipped by one alignment unit and scanning continues, so a single
        bad record does not discard the rest of a sealed segment. Rebuilds
        the free list and marks segments that hold any record as sealed.
        Payloads are not read here; the adapter verifies each recovered
        object on its first load. Must run before any I/O.
        """
        headers: list[tuple[int, int, list[tuple[int, ObjectHeader]]]] = []
        max_clock = 0
        hdr = _scratch.view("segment", SEGMENT_HEADER_BYTES)
        obj = _scratch.view("header", OBJECT_HEADER_BYTES)
        free = []
        self.scan_resyncs = 0
        self.scan_skipped_bytes = 0
        for seg in range(self.num_segments):
            base = self.segment_offset(seg)
            n = os.preadv(self.fd, [hdr], base)
            epoch = decode_segment_header(bytes(hdr[:n]), self.device_uuid, seg)
            state = self.segments[seg]
            state.deletes = 0
            state.min_seq = 0
            state.max_seq = 0
            state.delete_seq_max = 0
            if epoch is None:
                free.append(seg)
                continue
            max_clock = max(max_clock, epoch)
            records = []
            off = SEGMENT_HEADER_BYTES
            while off + OBJECT_HEADER_BYTES <= self.segment_bytes:
                n = os.preadv(self.fd, [obj], base + off)
                header = ObjectHeader.decode(obj[:n])
                if header is None:
                    if self._clean:
                        # A cleanly closed device has no torn current
                        # record; the rest of the segment is stale.
                        break
                    found = self._find_next_record(base, off, epoch)
                    if found is None:
                        break
                    self.scan_resyncs += 1
                    self.scan_skipped_bytes += found[0] - off
                    off = found[0]
                    continue
                if header.epoch != epoch:
                    break  # stale tail from a previous use of this segment
                span = record_span(header, self.align)
                if off + span > self.segment_bytes:
                    break
                records.append((off, header))
                max_clock = max(max_clock, header.seq)
                if state.min_seq == 0 or header.seq < state.min_seq:
                    state.min_seq = header.seq
                if header.seq > state.max_seq:
                    state.max_seq = header.seq
                if header.is_delete:
                    state.deletes += 1
                    if header.seq > state.delete_seq_max:
                        state.delete_seq_max = header.seq
                off += span
            state.epoch = epoch
            state.write_off = off
            if records:
                headers.append((seg, epoch, records))
            else:
                free.append(seg)
        found = []
        for seg, epoch, records in headers:
            self.segments[seg].state = SEALED
            found.append((seg, epoch, records))
        self.free = deque(sorted(free))
        return max_clock, found

    # ------------------------------------------------------------------
    # Allocation
    # ------------------------------------------------------------------

    def free_fraction(self) -> float:
        with self.lock:
            return len(self.free) / self.num_segments

    def _find_next_record(
        self, base: int, off: int, epoch: int
    ) -> Optional[tuple[int, ObjectHeader]]:
        """Find the next record of this segment's epoch after a torn one.

        Reads 1 MiB at a time and checks only 4 KiB-aligned candidates that
        start with a record magic, so a stale tail costs one read per MiB.
        Scans at most ``_resync_limit`` bytes past ``off``.
        """
        probe = _scratch.view("scan-probe", 1 << 20)
        limit = min(self.segment_bytes, off + self._resync_limit)
        pos = off + READ_ALIGN
        while pos + OBJECT_HEADER_BYTES <= limit:
            size = min(1 << 20, self.segment_bytes - pos)
            n = os.preadv(self.fd, [probe[:size]], base + pos)
            if n < OBJECT_HEADER_BYTES:
                return None
            for rel in range(0, n - OBJECT_HEADER_BYTES + 1, READ_ALIGN):
                cand = probe[rel : rel + OBJECT_HEADER_BYTES]
                if bytes(cand[:8]) not in (b"KVLOGOB1", b"KVLOGDL1"):
                    continue
                header = ObjectHeader.decode(cand)
                if header is not None and header.epoch == epoch:
                    return pos + rel, header
            pos += n
        return None

    def allocate(
        self, span: int, next_epoch: Callable[[], int], deletes: int = 0
    ) -> Optional[tuple[int, int, int]]:
        """Reserve ``span`` contiguous bytes: ``(seg, offset, epoch)`` or ``None``.

        ``deletes`` marks the reservation as tombstones so reclaim can keep
        the segment until it is the oldest sealed one. The caller must call
        ``write_done(seg)`` exactly once for every successful reservation.
        Opening a segment writes its header first, so recovery never sees
        objects in a segment whose header is missing.
        """
        if span > self.segment_bytes - SEGMENT_HEADER_BYTES:
            raise ValueError("object larger than a segment")
        placed = self._reserve(span, deletes)
        if placed is not False:
            return placed
        # Open a new segment. Only one thread opens at a time, and the
        # segment becomes visible to others only after its header is on
        # the device, so no object can land in a segment that is rolled back.
        with self._open_lock:
            placed = self._reserve(span, deletes)
            if placed is not False:
                return placed
            with self.lock:
                if not self.free:
                    return None
                seg = self.free.popleft()
                s = self.segments[seg]
                s.state = OPEN
                s.epoch = next_epoch()
                s.objects = set()
                s.deletes = deletes
                epoch = s.epoch
            hdr = _scratch.view("segment", SEGMENT_HEADER_BYTES)
            hdr[:] = encode_segment_header(self.device_uuid, seg, epoch)
            error = None
            try:
                ok = os.pwritev(self.fd, [hdr], self.segment_offset(seg)) == len(hdr)
            except OSError as e:
                logger.warning(
                    "kvlog segment header write failed on %s: %s", self.path, e
                )
                ok = False
                error = e
            with self.lock:
                if not ok:
                    s.state = FREE
                    self.free.append(seg)
                else:
                    s.write_off = SEGMENT_HEADER_BYTES + span
                    s.pending_writes = 1
                    self.open_seg = seg
            if not ok:
                # Raise, so the worker classifies this as an I/O error and
                # counts it; returning None would look like "device full" and
                # the count would be reset by the same completion (design 7.9).
                raise OSError(
                    f"segment header write failed on {self.path}"
                ) from error
            return seg, SEGMENT_HEADER_BYTES, epoch

    def _reserve(self, span: int, deletes: int = 0):
        """Reserve in the open segment: a placement, ``None`` or ``False``.

        ``None`` means the device cannot take the object; ``False`` means a
        new segment must be opened first.
        """
        with self.lock:
            if self.failed:
                return None
            if self.open_seg is not None:
                s = self.segments[self.open_seg]
                if s.write_off + span <= self.segment_bytes:
                    off = s.write_off
                    s.write_off += span
                    s.pending_writes += 1
                    s.deletes += deletes
                    return self.open_seg, off, s.epoch
                s.state = SEALED
                self.open_seg = None
            return False

    def write_done(self, seg: int) -> None:
        with self.lock:
            self.segments[seg].pending_writes -= 1

    def oldest_sealed(self, skip: set[int]) -> Optional[int]:
        """Return the sealed segment with the lowest epoch, if any."""
        with self.lock:
            best = None
            for seg, s in enumerate(self.segments):
                if s.state != SEALED or s.pending_writes or seg in skip:
                    continue
                if best is None or s.epoch < self.segments[best].epoch:
                    best = seg
            return best

    def release(self, seg: int) -> bool:
        """Invalidate a segment on disk, then return it to the free list.

        Without the on-disk invalidation a restart would scan the segment's
        still-valid headers and resurrect every object evicted from it. The
        header is zeroed before the segment is offered to allocators, so no
        open can race the invalidation. On failure the segment is not made
        allocatable, so it can never be reused with stale headers.
        """
        zero = _scratch.view("segment-zero", SEGMENT_HEADER_BYTES)
        zero[:] = bytes(SEGMENT_HEADER_BYTES)
        ok = False
        try:
            ok = os.pwritev(self.fd, [zero], self.segment_offset(seg)) == len(zero)
        except OSError as e:
            logger.warning(
                "kvlog: cannot invalidate segment %d on %s: %s", seg, self.path, e
            )
        if not ok:
            with self.lock:
                self.release_failures += 1
            return False
        with self.lock:
            s = self.segments[seg]
            s.state = FREE
            s.objects = set()
            s.deletes = 0
            self.release_failures = 0
            self.free.append(seg)
        return True

    def is_oldest_sealed(self, seg: int) -> bool:
        """Whether ``seg`` is the oldest sealed segment on this device."""
        with self.lock:
            s = self.segments[seg]
            if s.state != SEALED:
                return False
            for i, other in enumerate(self.segments):
                if i == seg or other.state != SEALED:
                    continue
                if other.pending_writes or other.epoch < s.epoch:
                    return False
            return True

    def write_deletes(
        self, off: int, items: list[tuple[bytes, int]], epoch: int
    ) -> bool:
        """Write a contiguous run of tombstones ``(ident, seq)`` at ``off``."""
        buf = _scratch.view("deletes", TOMBSTONE_BYTES * len(items))
        for i, (ident, seq) in enumerate(items):
            finish_tombstone(
                buf[i * TOMBSTONE_BYTES : (i + 1) * TOMBSTONE_BYTES],
                tombstone_template(ident, seq),
                epoch,
            )
        total = TOMBSTONE_BYTES * len(items)
        try:
            written = os.pwritev(self.fd, [buf], off)
        except OSError as e:
            logger.warning("kvlog tombstone write failed on %s: %s", self.path, e)
            return False
        with self._cv:
            self.bytes_written += written
        return written == total

    # ------------------------------------------------------------------
    # Run I/O (runs on worker threads)
    # ------------------------------------------------------------------

    def _iov(
        self, items: list[RunItem], span_of: Callable[[int], int], use: str
    ) -> tuple[list[memoryview], list[tuple[memoryview, memoryview]], memoryview]:
        """Build the iovec of a run.

        Each object contributes its header slot, the aligned part of its
        payload taken directly from the caller's buffer, and an aligned tail
        from scratch. Returns the iovec, the (tail, payload part) pairs to
        copy, and the headers region.
        """
        headers = _scratch.view(use + "-hdr", OBJECT_HEADER_BYTES * len(items))
        tails_needed = 0
        plans = []
        for it in items:
            # Submit time precomputes this plan; fall back for callers that
            # build a raw RunItem.
            main = getattr(it, "main", -1)
            tail_len = getattr(it, "tail", -1)
            if main < 0 or tail_len < 0:
                region = span_of(it.length) - OBJECT_HEADER_BYTES
                main = it.length - it.length % READ_ALIGN
                if main and it.ptr % READ_ALIGN:
                    main = 0
                tail_len = region - main
            plans.append((main, tail_len))
            tails_needed += tail_len
        tails = _scratch.view(use + "-tail", tails_needed)
        iov: list[memoryview] = []
        copies = []
        t = 0
        for i, (it, (main, tail_len)) in enumerate(zip(items, plans, strict=True)):
            iov.append(headers[i * OBJECT_HEADER_BYTES : (i + 1) * OBJECT_HEADER_BYTES])
            if main:
                iov.append(it.payload[:main])
            if tail_len:
                tail = tails[t : t + tail_len]
                t += tail_len
                iov.append(tail)
                copies.append((tail, it.payload[main : it.length]))
        return iov, copies, headers

    def write_run(
        self, off: int, items: list[RunItem], epoch: int
    ) -> tuple[list[bool], bool]:
        """Write contiguous objects starting at ``off`` in one request."""
        iov, copies, headers = self._iov(
            items, lambda n: object_span(n, self.align), "w"
        )
        for i, it in enumerate(items):
            phash = getattr(it, "phash", -1)
            if phash < 0:
                phash = payload_hash(it.payload[: it.length])
            finish_header(
                headers[i * OBJECT_HEADER_BYTES : (i + 1) * OBJECT_HEADER_BYTES],
                it.template,
                epoch,
                phash,
            )
        for tail, part in copies:
            tail[: len(part)] = part
        total = sum(object_span(it.length, self.align) for it in items)
        n = os.pwritev(self.fd, iov, off)
        with self._cv:
            self.bytes_written += n
        return [n == total] * len(items), n != total

    def read_run(self, off: int, items: list[RunItem]) -> tuple[list[bool], bool]:
        """Read contiguous objects starting at ``off`` in one request.

        Reads each object's whole write span (up to one alignment unit more
        than needed) so the run stays a single contiguous request.
        """
        iov, copies, headers = self._iov(
            items, lambda n: object_span(n, self.align), "r"
        )
        total = sum(object_span(it.length, self.align) for it in items)
        n = os.preadv(self.fd, iov, off)
        with self._cv:
            self.bytes_read += n
        if n != total:
            return [False] * len(items), True
        ok = []
        for i, it in enumerate(items):
            h = headers[i * OBJECT_HEADER_BYTES : (i + 1) * OBJECT_HEADER_BYTES]
            ok.append(
                h[IDENT_SLICE] == it.ident
                and int.from_bytes(h[LENGTH_SLICE], "little") == it.length
            )
        for tail, part in copies:
            part[:] = tail[: len(part)]
        for i, it in enumerate(items):
            if ok[i] and (it.verify or self.verify_on_read):
                header = ObjectHeader.decode(
                    headers[i * OBJECT_HEADER_BYTES : (i + 1) * OBJECT_HEADER_BYTES]
                )
                ok[i] = (
                    header is not None
                    and payload_hash(it.payload[: it.length]) == header.payload_hash
                )
        return ok, False

    # ------------------------------------------------------------------
    # Queue: reads before writes, bounded bytes in flight
    # ------------------------------------------------------------------

    def submit(self, op: IoOp, is_read: bool) -> None:
        op.t_enqueue = time.monotonic()
        with self._cv:
            if not self._stopping:
                (self._reads if is_read else self._writes).append(op)
                self._cv.notify()
                return
        op.done([False] * op.count)

    def _pick(self) -> Optional[tuple[deque[IoOp], bool]]:
        """Choose the next queue (and kind), or None if nothing can start.

        Reads have priority, but a write that has waited write_age_s is
        dispatched ahead of them. To keep the mirror case safe, an aged
        write may preempt reads at most once in a row: ``_read_owed`` then
        forces the next dispatchable read before another aged write. Each
        kind always keeps two ops in flight so the device never idles while
        a worker prepares an op (hashing, headers), even when one op exceeds
        that kind's byte cap.
        """
        read_ok = bool(self._reads) and (
            self._inflight_read_bytes < self._read_cap or self._inflight_read_ops < 2
        )
        write_ok = bool(self._writes) and (
            self._inflight_write_bytes < self._write_cap
            or self._inflight_write_ops < 2
        )
        if not read_ok and not write_ok:
            return None
        aged = (
            write_ok
            and self._write_age_s > 0
            and not self._read_owed
            and time.monotonic() - self._writes[0].t_enqueue >= self._write_age_s
        )
        if write_ok and (not read_ok or aged):
            if aged and read_ok:
                self._read_owed = True
            return self._writes, False
        self._read_owed = False
        return self._reads, True

    def _next(self) -> Optional[tuple[IoOp, bool]]:
        with self._cv:
            while True:
                if self._stopping:
                    return None
                pick = self._pick()
                if pick is not None:
                    queue, is_read = pick
                    op = queue.popleft()
                    if is_read:
                        self._inflight_read_bytes += op.nbytes
                        self._inflight_read_ops += 1
                    else:
                        self._inflight_write_bytes += op.nbytes
                        self._inflight_write_ops += 1
                    if self._pick() is not None:
                        # Hand the next op to another idle worker.
                        self._cv.notify()
                    return op, is_read
                self._cv.wait()

    def _worker(self) -> None:
        while True:
            picked = self._next()
            if picked is None:
                return
            op, is_read = picked
            try:
                results, io_failed = op.run()
            except Exception as e:
                # A worker must survive any error, or the op's task never
                # completes and the controller waits on it forever.
                logger.warning("kvlog I/O error on %s: %s", self.path, e)
                results, io_failed = [False] * op.count, True
            with self._cv:
                if is_read:
                    self._inflight_read_bytes -= op.nbytes
                    self._inflight_read_ops -= 1
                else:
                    self._inflight_write_bytes -= op.nbytes
                    self._inflight_write_ops -= 1
                if io_failed is not None:
                    # None means no I/O was attempted (device full): it must
                    # neither reset the streak nor add to it.
                    self.consecutive_errors = (
                        self.consecutive_errors + 1 if io_failed else 0
                    )
                self._cv.notify()
            try:
                op.done(results)
            except Exception:
                # A failing listener or callback must not kill the worker.
                logger.exception("kvlog completion callback failed on %s", self.path)

    def queued(self) -> tuple[int, int]:
        with self._cv:
            return len(self._reads), len(self._writes)

    def close(self) -> None:
        with self._cv:
            self._stopping = True
            pending = list(self._reads) + list(self._writes)
            self._reads.clear()
            self._writes.clear()
            self._cv.notify_all()
        for op in pending:
            try:
                op.done([False] * op.count)
            except Exception:
                logger.exception("kvlog completion callback failed on %s", self.path)
        for t in self._threads:
            t.join()
        self._mark_clean()
        os.close(self.fd)
