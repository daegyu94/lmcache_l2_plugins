# SPDX-License-Identifier: Apache-2.0
"""kvlog: a KV-aware, log-structured L2 adapter over several local NVMe SSDs.

Each device is an append-only log of large segments (``device.py``). The
adapter owns placement, the in-memory index and eviction:

- Prefix-striped placement (PSP). A lookup sends one row of keys per
  (object group, kv rank), each in chunk order. The adapter remembers each
  missing key's chunk position ``j``, its rank slot ``r`` and the chain's base
  device ``b``. The store that follows places rank ``r``'s extent ``e(j)`` on
  window slot ``(r + R * e) % w`` starting at ``b``. Extents hold 1, 2, 4, ...
  chunks, so short prefixes fan out over the window and long ones still read
  in large extents. Any prefix is spread evenly over the ``w`` devices.
- Eviction is reclaiming a whole segment, oldest epoch first, without copying.
  When an object goes, the other rank and group objects of its chunk go too,
  since a chunk with missing ranks cannot be used.
- Recovery reads segment and object headers; there is no journal.

See ``docs/design/kvlog/`` for the full design.
"""

# Future
from __future__ import annotations

# Standard
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Iterator, Optional
import math
import os
import re
import threading
import time

# Third Party
from lmcache.lmcache_native import Bitmap
from lmcache.v1.common.logging import init_logger
from lmcache.v1.distributed.api import (
    KeyEntry,
    KeyListPage,
    MemoryResidency,
    MemorySegment,
    MemoryTags,
)
from lmcache.v1.distributed.internal_api import L2StoreResult
from lmcache.v1.distributed.key_codec import decode_storage_key, encode_storage_key
from lmcache.v1.distributed.l2_adapters.base import L2AdapterInterface, L2TaskId
from lmcache.v1.distributed.l2_adapters.config import L2AdapterConfigBase
from lmcache.v1.platform import create_event_notifier
import xxhash

# First Party
from lmcache_l2_plugins.kvlog.device import (
    FREE,
    MAX_RUN_BYTES,
    MAX_RUN_OBJECTS,
    DeviceLog,
    IoOp,
    RunItem,
    buffer_address,
)
from lmcache_l2_plugins.kvlog.format import (
    OBJECT_HEADER_BYTES,
    READ_ALIGN,
    SEGMENT_HEADER_BYTES,
    TOMBSTONE_BYTES,
    ObjectHeader,
    gang_hash,
    header_template,
    identity_hash,
    object_span,
)

if TYPE_CHECKING:
    # Third Party
    from lmcache.v1.distributed.api import MemoryLayoutDesc, ObjectKey
    from lmcache.v1.distributed.internal_api import L2AdapterListener
    from lmcache.v1.memory_management import MemoryObj

logger = init_logger(__name__)

_PLACEMENTS = ("psp", "hash")


def _world_size(kv_rank: int) -> int:
    return max(1, (kv_rank >> 24) & 0xFF)


def _local_rank(kv_rank: int) -> int:
    return kv_rank & 0xFF


def _ident(key: ObjectKey) -> tuple[bytes, bytes]:
    storage_key = encode_storage_key(key).encode()
    return identity_hash(storage_key), storage_key


def _alignment_plan(length: int, ptr: int, align: int) -> tuple[int, int]:
    """Return (aligned main bytes, scratch tail bytes) of one object."""
    region = object_span(length, align) - OBJECT_HEADER_BYTES
    main = length - length % READ_ALIGN
    if main and ptr % READ_ALIGN:
        main = 0
    return main, region - main


def _pcie_root(path: str) -> str:
    """Return the PCIe root complex of an NVMe namespace, or ``""``.

    With native NVMe multipath ``/sys/block/nvmeXnY/device`` is the
    subsystem, not a PCI device, so the controller ``nvmeX`` is resolved
    through ``/sys/class/nvme`` instead.
    """
    name = os.path.basename(os.path.realpath(path))
    m = re.fullmatch(r"(nvme\d+)n\d+", name)
    candidates = [f"/sys/block/{name}/device/device"]
    if m:
        candidates.insert(0, f"/sys/class/nvme/{m.group(1)}/device")
    for link in candidates:
        try:
            dev = os.path.realpath(link)
        except OSError:
            continue
        for part in dev.split("/"):
            if part.startswith("pci"):
                return part
    return ""


def _group_roots(paths: list[str]) -> list[int]:
    """Order device slots so each root complex's devices are adjacent.

    A stripe window of ``w`` consecutive devices then spans as few root
    complexes as possible, which bounds what one root complex fault takes.
    """
    groups: OrderedDict[str, list[int]] = OrderedDict()
    for slot, path in enumerate(paths):
        groups.setdefault(_pcie_root(path), []).append(slot)
    return [slot for group in groups.values() for slot in group]


def stripe_slot(rank: int, ranks: int, pos: int, u_max: int, width: int) -> int:
    """Return the window slot of chunk ``pos`` of rank slot ``rank``.

    Each rank's chunks form extents of 1, 2, 4, ... up to ``u_max`` chunks,
    ``width // ranks`` extents per size, so the first chunks of a chain fan
    out over the whole window and deep ones are read in large extents.
    """
    per_round = max(1, width // ranks)
    extent = 0
    start = 0
    size = 1
    while True:
        span = per_round * size
        if pos < start + span or size >= u_max:
            extent += (pos - start) // size
            break
        start += span
        extent += per_round
        size = min(size * 2, u_max)
    return (rank + ranks * extent) % width


def _candidate_order(
    perm: list[int], base: int, slot: int, width: int
) -> Iterator[int]:
    """Yield device slots: the target, the rest of its window, then others."""
    n = len(perm)
    window = [perm[(base + (slot + k) % width) % n] for k in range(width)]
    yield from window
    if width < n:
        inside = set(window)
        for k in range(n):
            s = perm[(base + k) % n]
            if s not in inside:
                yield s


class KvlogL2AdapterConfig(L2AdapterConfigBase):
    """Config for the kvlog multi-NVMe L2 adapter.

    Fields:
    - pool_name: name written to every device; a device from another pool
      is refused.
    - devices: list of whole block devices (or files, for tests).
    - capacity_bytes: bytes used per device, 0 = the whole device.
    - format_if_empty: format devices that have no kvlog superblock. This
      destroys their contents; the default refuses them.
    - segment_bytes: segment size (default 1 GiB, a 32 MiB multiple).
    - align_bytes: write alignment (default 16 KiB).
    - use_odirect: open devices with O_DIRECT (default true).
    - placement: ``psp`` (default) or ``hash`` (for comparison).
    - stripe_width: devices one chain spreads over, 0 = all (default 0).
      Smaller windows limit how many chains one device failure truncates.
    - stripe_unit_target_bytes: largest extent of consecutive chunks of one
      rank kept on one device (default 8 MiB).
    - io_threads_per_device: I/O threads per device (default 4).
    - max_inflight_bytes_per_device: write bytes handed to a device at once
      (default 64 MiB). Reads get a separate quarter-size budget, so a long
      write stream never blocks them.
    - write_age_ms: a write waiting this long is dispatched ahead of reads
      (default 50), so a continuous read stream cannot starve stores.
    - reclaim_low_watermark / reclaim_high_watermark: free segment fractions
      that start and stop reclaim (default 0.05 / 0.08).
    - reclaim_lock_wait_ms: how long reclaim waits for a locked segment.
    - chain_hint_ttl_sec / chain_hint_max: lifetime and bound of the
      placement hints recorded at lookup.
    - fail_threshold: consecutive I/O errors that fail a device.
    - delete_wait_ms: how long delete waits for earlier-seq stores to land
      before giving up and letting the caller retry (default 2000).
    - verify_payload_on_read: check every loaded payload against its hash
      (default false). Torn writes are caught at recovery either way.
    """

    def __init__(
        self,
        pool_name: str,
        devices: list[str],
        capacity_bytes: int = 0,
        format_if_empty: bool = False,
        segment_bytes: int = 1 << 30,
        align_bytes: int = 16 << 10,
        use_odirect: bool = True,
        placement: str = "psp",
        stripe_width: int = 0,
        stripe_unit_target_bytes: int = 8 << 20,
        io_threads_per_device: int = 4,
        max_inflight_bytes_per_device: int = 64 << 20,
        write_age_ms: int = 50,
        reclaim_low_watermark: float = 0.05,
        reclaim_high_watermark: float = 0.08,
        reclaim_lock_wait_ms: int = 200,
        chain_hint_ttl_sec: float = 300.0,
        chain_hint_max: int = 1 << 20,
        fail_threshold: int = 8,
        delete_wait_ms: int = 2000,
        verify_payload_on_read: bool = False,
    ):
        super().__init__()
        self.pool_name = pool_name
        self.devices = devices
        self.capacity_bytes = capacity_bytes
        self.format_if_empty = format_if_empty
        self.segment_bytes = segment_bytes
        self.align_bytes = align_bytes
        self.use_odirect = use_odirect
        self.placement = placement
        self.stripe_width = stripe_width
        self.stripe_unit_target_bytes = stripe_unit_target_bytes
        self.io_threads_per_device = io_threads_per_device
        self.max_inflight_bytes_per_device = max_inflight_bytes_per_device
        self.write_age_ms = write_age_ms
        self.reclaim_low_watermark = reclaim_low_watermark
        self.reclaim_high_watermark = reclaim_high_watermark
        self.reclaim_lock_wait_ms = reclaim_lock_wait_ms
        self.chain_hint_ttl_sec = chain_hint_ttl_sec
        self.chain_hint_max = chain_hint_max
        self.fail_threshold = fail_threshold
        self.delete_wait_ms = delete_wait_ms
        self.verify_payload_on_read = verify_payload_on_read

    @classmethod
    def from_dict(cls, d: dict) -> "KvlogL2AdapterConfig":
        def pos_int(name: str, default: int, allow_zero: bool = False) -> int:
            v = d.get(name, default)
            if isinstance(v, bool) or not isinstance(v, int):
                raise ValueError(f"{name} must be an integer")
            if v < 0 or (v == 0 and not allow_zero):
                raise ValueError(f"{name} must be positive")
            return v

        def boolean(name: str, default: bool) -> bool:
            v = d.get(name, default)
            if not isinstance(v, bool):
                raise ValueError(f"{name} must be a boolean")
            return v

        def fraction(name: str, default: float) -> float:
            v = d.get(name, default)
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                raise ValueError(f"{name} must be a number")
            if not 0 < v < 1:
                raise ValueError(f"{name} must be in (0, 1)")
            return float(v)

        pool_name = d.get("pool_name")
        if not isinstance(pool_name, str) or not 0 < len(pool_name.encode()) <= 32:
            raise ValueError("pool_name must be a string of 1 to 32 bytes")
        devices = d.get("devices")
        if (
            not isinstance(devices, list)
            or not devices
            or not all(isinstance(p, str) and p for p in devices)
        ):
            raise ValueError("devices must be a non-empty list of paths")
        if len({os.path.realpath(p) for p in devices}) != len(devices):
            raise ValueError("devices must not repeat")
        placement = d.get("placement", "psp")
        if placement not in _PLACEMENTS:
            raise ValueError(f"placement must be one of {_PLACEMENTS}")
        stripe_width = pos_int("stripe_width", 0, allow_zero=True)
        if stripe_width > len(devices):
            raise ValueError("stripe_width must not exceed the number of devices")
        align = pos_int("align_bytes", 16 << 10)
        if align % READ_ALIGN or align & (align - 1):
            raise ValueError("align_bytes must be a power of two >= 4096")
        segment_bytes = pos_int("segment_bytes", 1 << 30)
        if segment_bytes % (32 << 20):
            raise ValueError("segment_bytes must be a multiple of 32 MiB")
        low = fraction("reclaim_low_watermark", 0.05)
        high = fraction("reclaim_high_watermark", 0.08)
        if high <= low:
            raise ValueError("reclaim_high_watermark must exceed the low one")
        ttl = d.get("chain_hint_ttl_sec", 300.0)
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or ttl <= 0:
            raise ValueError("chain_hint_ttl_sec must be positive")
        return cls(
            pool_name=pool_name,
            devices=list(devices),
            capacity_bytes=pos_int("capacity_bytes", 0, allow_zero=True),
            format_if_empty=boolean("format_if_empty", False),
            segment_bytes=segment_bytes,
            align_bytes=align,
            use_odirect=boolean("use_odirect", True),
            placement=placement,
            stripe_width=stripe_width,
            stripe_unit_target_bytes=pos_int("stripe_unit_target_bytes", 8 << 20),
            io_threads_per_device=pos_int("io_threads_per_device", 4),
            max_inflight_bytes_per_device=pos_int(
                "max_inflight_bytes_per_device", 64 << 20
            ),
            write_age_ms=pos_int("write_age_ms", 50, True),
            reclaim_low_watermark=low,
            reclaim_high_watermark=high,
            reclaim_lock_wait_ms=pos_int("reclaim_lock_wait_ms", 200, True),
            chain_hint_ttl_sec=float(ttl),
            chain_hint_max=pos_int("chain_hint_max", 1 << 20),
            fail_threshold=pos_int("fail_threshold", 8),
            delete_wait_ms=pos_int("delete_wait_ms", 2000, True),
            verify_payload_on_read=boolean("verify_payload_on_read", False),
        )

    @classmethod
    def help(cls) -> str:
        return (
            "kvlog L2 adapter config fields:\n"
            "- pool_name (str): pool written to every device (required)\n"
            "- devices (list[str]): whole block devices or files (required)\n"
            "- capacity_bytes (int): bytes used per device, 0 = all\n"
            "- format_if_empty (bool): format devices without a kvlog "
            "superblock, destroying their contents (default false)\n"
            "- segment_bytes (int): segment size (default 1 GiB)\n"
            "- align_bytes (int): write alignment (default 16 KiB)\n"
            "- use_odirect (bool): open devices with O_DIRECT (default true)\n"
            "- placement (str): 'psp' (default) or 'hash'\n"
            "- stripe_width (int): devices per chain, 0 = all (default 0)\n"
            "- stripe_unit_target_bytes (int): default 8 MiB\n"
            "- io_threads_per_device (int): default 4\n"
            "- max_inflight_bytes_per_device (int): default 64 MiB\n"
            "- reclaim_low_watermark, reclaim_high_watermark (float): "
            "default 0.05, 0.08\n"
            "- reclaim_lock_wait_ms (int): default 200\n"
            "- chain_hint_ttl_sec (float), chain_hint_max (int)\n"
            "- fail_threshold (int): default 8\n"
            "- verify_payload_on_read (bool): default false\n"
        )


@dataclass(slots=True)
class _Entry:
    key: "ObjectKey"
    dev: int
    seg: int
    off: int
    length: int
    gang: int
    epoch: int = 0
    seq: int = 0
    locks: int = 0
    hits: int = 0
    last_hit: float = 0.0
    # False for recovered objects until a load has checked the payload hash:
    # a write torn by a crash, or lost from a device cache, is caught there.
    verified: bool = True


@dataclass(slots=True)
class _Hint:
    base: int
    pos: int
    ranks: int
    rank: int
    expires: float


class _Plan:
    """One object of a store task, from planning to its final device."""

    __slots__ = (
        "key",
        "obj",
        "ident",
        "storage_key",
        "length",
        "base",
        "slot",
        "gang",
        "tried",
        "payload",
        "ptr",
        "template",
        "phash",
        "main",
        "tail",
        "seq",
    )

    def __init__(
        self, key, obj, ident, storage_key, length, base, slot, seq
    ) -> None:
        self.key = key
        self.obj = obj
        self.ident = ident
        self.storage_key = storage_key
        self.length = length
        self.base = base
        self.slot = slot
        self.seq = seq
        self.gang = gang_hash(
            key.model_name, _world_size(key.kv_rank), key.chunk_hash, key.cache_salt
        )
        self.tried: set[int] = set()
        self.payload = None
        self.ptr = 1
        self.template = b""
        self.phash = -1
        self.main = -1
        self.tail = -1

    def prepare(self, align: int) -> None:
        """Build what the device worker needs, outside the in-flight window.

        The payload hash is deliberately NOT computed here: submit runs on
        one StoreController thread, while the device workers hash 60-way in
        parallel (xxhash releases the GIL). write_run fills phash when it is
        still -1.
        """
        self.payload = self.obj.byte_array.cast("B")
        self.ptr = buffer_address(self.obj)
        self.template = header_template(
            self.length, self.ident, self.gang, self.storage_key, self.seq
        )
        self.main, self.tail = _alignment_plan(self.length, self.ptr, align)


class _Task:
    """Counts the I/O ops of one submitted task down to completion."""

    __slots__ = ("remaining", "ok", "bytes", "keys", "sizes", "bitmap", "lock")

    def __init__(self, n: int, bitmap: Optional[Bitmap] = None) -> None:
        self.remaining = n
        self.ok = True
        self.bytes = 0
        self.keys: list[ObjectKey] = []
        self.sizes: list[int] = []
        self.bitmap = bitmap
        self.lock = threading.Lock()

    def finish(self, done: list[tuple[bool, Optional[ObjectKey], int]]) -> bool:
        """Record finished objects; return whether they were the task's last.

        Each entry is ``(ok, key or None, length)``; a successful entry with
        no key counts as done but is not reported (a duplicate).
        """
        with self.lock:
            for ok, key, length in done:
                if not ok:
                    self.ok = False
                elif key is not None:
                    self.keys.append(key)
                    self.sizes.append(length)
                    self.bytes += length
            self.remaining -= len(done)
            return self.remaining == 0


class _FailedDevice:
    """Stand-in for a device that could not be opened at startup.

    The rest of the pool keeps serving. Placement and retry already skip a
    device whose ``failed`` flag is set, and any op submitted here completes
    as failed, so one missing namespace does not take the pool down.
    """

    def __init__(self, slot: int, path: str) -> None:
        self.slot = slot
        self.path = path
        self.failed = True
        self.consecutive_errors = 0
        self.segments: list = []
        self.bytes_written = 0
        self.bytes_read = 0
        self.lock = threading.Lock()

    def free_fraction(self) -> float:
        return 0.0

    def queued(self) -> tuple[int, int]:
        return 0, 0

    def scan(self) -> tuple[int, list]:
        return 0, []

    def submit(self, op: Any, is_read: bool) -> None:
        try:
            op.done([False] * op.count)
        except Exception:
            logger.exception("kvlog completion callback failed on %s", self.path)

    def close(self) -> None:
        pass


class KvlogL2Adapter(L2AdapterInterface):
    """L2 adapter that keeps KV chunks in per-device segment logs."""

    def __init__(self, config: KvlogL2AdapterConfig, **_kwargs: Any) -> None:
        # Eviction is the adapter's own segment reclaim, so the controller's
        # global eviction stays off.
        super().__init__(max_capacity_bytes=0)
        self._cfg = config
        self._store_efd = create_event_notifier()
        self._lookup_efd = create_event_notifier()
        self._load_efd = create_event_notifier()

        self._lock = threading.Lock()
        self._index: dict[bytes, _Entry] = {}
        self._gangs: dict[int, set[bytes]] = {}
        self._hints: OrderedDict[bytes, _Hint] = OrderedDict()
        self._next_task_id: L2TaskId = 0
        self._store_results: dict[L2TaskId, L2StoreResult] = {}
        self._lookup_results: dict[L2TaskId, Bitmap] = {}
        self._load_results: dict[L2TaskId, Bitmap] = {}
        # One monotonic clock orders both segment epochs and record
        # sequences, so a tombstone always outranks an earlier store and a
        # later re-store outranks the tombstone.
        self._epoch_lock = threading.Lock()
        self._clock = 0
        # ident -> the strongest delete seq seen at runtime. A store plan
        # with a lower seq must not insert after its delete.
        self._deleted: dict[bytes, int] = {}
        # Store tasks still in flight, for delete's bounded wait: a delete
        # must not write its tombstone before an earlier-seq store lands.
        self._inflight: dict[L2TaskId, tuple[int, set[bytes]]] = {}
        self._inflight_cv = threading.Condition(self._lock)
        self._stats = dict.fromkeys(
            (
                "stored",
                "dedup",
                "shed",
                "store_failures",
                "loaded",
                "load_failures",
                "hint_hits",
                "hint_misses",
                "reclaimed_segments",
                "reclaimed_objects",
                "gang_drops",
                "torn_dropped",
                "deleted_tombstoned",
                "tombstone_bytes",
                "delete_io_errors",
                "psp_fallbacks",
            ),
            0,
        )

        self._devices: list[DeviceLog | _FailedDevice] = []
        try:
            for slot, path in enumerate(config.devices):
                try:
                    dev = DeviceLog(
                        slot,
                        path,
                        pool_name=config.pool_name,
                        capacity_bytes=config.capacity_bytes,
                        segment_bytes=config.segment_bytes,
                        align=config.align_bytes,
                        use_odirect=config.use_odirect,
                        format_if_empty=config.format_if_empty,
                        io_threads=config.io_threads_per_device,
                        max_inflight_bytes=config.max_inflight_bytes_per_device,
                        write_age_ms=config.write_age_ms,
                        verify_on_read=config.verify_payload_on_read,
                    )
                except OSError as e:
                    # One missing or unreadable namespace must not take the
                    # whole pool down; the other devices keep serving.
                    logger.error(
                        "kvlog: cannot open %s, marking it failed: %s", path, e
                    )
                    dev = _FailedDevice(slot, path)
                self._devices.append(dev)
            self._perm = _group_roots(config.devices)
            self._slot_pos = {slot: i for i, slot in enumerate(self._perm)}
            self._width = config.stripe_width or len(self._devices)
            # One object must fit a segment; several share a run only up to
            # MAX_RUN_BYTES (and the segment).
            self._seg_cap = config.segment_bytes - SEGMENT_HEADER_BYTES
            self._run_cap = min(MAX_RUN_BYTES, self._seg_cap)
            self._recover()
            # Report the real aggregate capacity, but keep global eviction
            # off: kvlog reclaims whole segments itself (see the override of
            # supports_global_eviction). Computed after recovery so a device
            # that failed its scan contributes zero.
            self._max_capacity_bytes = sum(
                getattr(dev, "num_segments", 0) * getattr(dev, "segment_bytes", 0)
                for dev in self._devices
            )
        except BaseException:
            for dev in self._devices:
                dev.close()
            raise

        self._stopping = threading.Event()
        self._reclaim_wakeup = threading.Event()
        self._reclaimer = threading.Thread(
            target=self._reclaim_loop, name="kvlog-reclaim", daemon=True
        )
        self._reclaimer.start()
        logger.info(
            "kvlog pool %r: %d devices, width %d, %d objects recovered, placement %s",
            config.pool_name,
            len(self._devices),
            self._width,
            len(self._index),
            config.placement,
        )

    # ------------------------------------------------------------------
    # Event fds and listeners
    # ------------------------------------------------------------------

    def get_store_event_fd(self) -> int:
        return self._store_efd.fileno()

    def get_lookup_and_lock_event_fd(self) -> int:
        return self._lookup_efd.fileno()

    def get_load_event_fd(self) -> int:
        return self._load_efd.fileno()

    def register_listener(self, listener: L2AdapterListener) -> None:
        """Register ``listener`` and tell it about every stored key.

        Recovered keys exist before the storage manager registers its
        listeners, so they are replayed here.
        """
        super().register_listener(listener)
        with self._lock:
            entries = [(e.key, e.length) for e in self._index.values()]
        if entries:
            listener.on_l2_keys_stored([k for k, _ in entries], [s for _, s in entries])

    # ------------------------------------------------------------------
    # Store
    # ------------------------------------------------------------------

    def submit_store_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        task_id = self._new_task_id()
        plans: list[_Plan] = []
        rejected = 0
        # Key encoding and hashing are per-object Python work; keep them
        # outside the adapter lock so a large batch does not stall lookups.
        prepared = []
        for key, obj in zip(keys, objects, strict=True):
            ident, storage_key = _ident(key)
            prepared.append((key, obj, ident, storage_key, obj.get_size()))
        with self._lock:
            # Lock order: _lock -> _epoch_lock. No path takes them in the
            # reverse order (workers call _new_epoch without _lock).
            task_seq = self._new_seq()
            seen: set[bytes] = set()
            for key, obj, ident, storage_key, length in prepared:
                if ident in self._index or ident in seen:
                    self._stats["dedup"] += 1
                    continue
                seen.add(ident)
                if self._deleted.get(ident, -1) >= task_seq:
                    # A delete with a later seq already covers this key; do
                    # not write a record that can never be indexed.
                    rejected += 1
                    continue
                if len(storage_key) > OBJECT_HEADER_BYTES - 128 or (
                    object_span(length, self._cfg.align_bytes) > self._seg_cap
                ):
                    logger.warning(
                        "kvlog cannot store %s: key or object too large", key
                    )
                    rejected += 1
                    continue
                base, slot = self._target(key, ident, length)
                plans.append(
                    _Plan(
                        key,
                        obj,
                        ident,
                        storage_key,
                        length,
                        base,
                        slot,
                        task_seq,
                    )
                )
            if plans:
                self._inflight[task_id] = (
                    task_seq,
                    {p.ident for p in plans},
                )
        for p in plans:
            p.prepare(self._cfg.align_bytes)
        task = _Task(len(plans))
        if rejected:
            # Any object not written fails the task: the contract has no
            # partial store, and a caller may drop what it thinks is stored.
            task.ok = False
        if not plans:
            self._finish_store(task_id, task)
            return task_id
        for target, members in self._group_runs(plans):
            self._submit_write(task_id, task, target, members)
        return task_id

    def _group_runs(self, plans: list[_Plan]) -> list[tuple[int, list[_Plan]]]:
        """Group consecutive objects bound for the same device into runs.

        PSP gives a rank's next ``u`` chunks one device, and a store batch
        holds one rank's chunks in chain order, so these runs are long.
        """
        align = self._cfg.align_bytes
        n = len(self._devices)
        groups: list[tuple[int, list[_Plan]]] = []
        run_bytes = 0
        for p in plans:
            target = self._perm[(p.base + p.slot % self._width) % n]
            span = object_span(p.length, align)
            if (
                groups
                and groups[-1][0] == target
                and len(groups[-1][1]) < MAX_RUN_OBJECTS
                and run_bytes + span <= self._run_cap
            ):
                groups[-1][1].append(p)
                run_bytes += span
            else:
                groups.append((target, [p]))
                run_bytes = span
        return groups

    def _submit_write(
        self, task_id: L2TaskId, task: _Task, slot: int, members: list[_Plan]
    ) -> None:
        """Queue one run on device ``slot``.

        Space is allocated when a worker starts the write, so a slow queue
        never holds reserved but unwritten space. Everything else was
        prepared at submit (``_Plan.prepare``).
        """
        dev = self._devices[slot]
        align = self._cfg.align_bytes
        spans = [object_span(p.length, align) for p in members]
        state: dict = {}

        def run(dev=dev):
            placed = dev.allocate(sum(spans), self._new_epoch)
            if placed is None:
                # Full or failed: no I/O was attempted, so this must not
                # reset (or grow) the device's error streak.
                state["unplaced"] = True
                return [False] * len(members), None
            seg, off, epoch = placed
            state["seg"] = seg
            state["epoch"] = epoch
            offsets = []
            obj_off = off
            for span in spans:
                offsets.append(obj_off)
                obj_off += span
            state["offsets"] = offsets
            # _Plan carries payload, length, ptr and template, as RunItem does.
            return dev.write_run(dev.segment_offset(seg) + off, members, epoch)

        def done(results, dev=dev):
            if "seg" not in state and self._stopping.is_set():
                # Closing: the op never ran. Fail it instead of retrying.
                if task.finish([(False, p.key, p.length) for p in members]):
                    self._finish_store(task_id, task)
                return
            if state.get("unplaced") or "seg" not in state:
                # Full, failed or closed device: try each object elsewhere.
                # A full device was just reset to zero errors by the worker,
                # so this check is a no-op for it; an allocate-phase I/O
                # error, however, must count toward fail_threshold (design 7.9).
                self._check_device(dev)
                for p in members:
                    p.tried.add(dev.slot)
                self._retry_or_shed(task_id, task, members)
                return
            seg = state["seg"]
            epoch = state["epoch"]
            # Index before releasing the pending write: reclaim skips a
            # segment only while it still has pending writes. Insert the whole
            # run under one lock acquisition; byte accounting happens at the
            # same time so a later drop always subtracts what was recorded.
            entries = []
            positions = []
            for i, (ok, p, obj_off) in enumerate(
                zip(results, members, state["offsets"], strict=True)
            ):
                if ok:
                    entries.append(
                        (
                            p.key,
                            p.ident,
                            dev.slot,
                            seg,
                            obj_off,
                            p.length,
                            p.gang,
                            epoch,
                            p.seq,
                        )
                    )
                    positions.append(i)
            accepted = dict(
                zip(positions, self._insert_batch(entries), strict=True)
            )
            dev.write_done(seg)
            self._check_device(dev)
            # An entry may have vanished between the insert and here (device
            # failure, reclaim, delete). Report only the copies that still
            # map to this exact location and epoch.
            with self._lock:
                live = {}
                for i in positions:
                    if not accepted.get(i, False):
                        continue
                    p = members[i]
                    entry = self._index.get(p.ident)
                    live[i] = (
                        entry is not None
                        and entry.dev == dev.slot
                        and entry.seg == seg
                        and entry.off == state["offsets"][i]
                        and entry.epoch == epoch
                    )
            finished = []
            retry = []
            for i, (ok, p) in enumerate(zip(results, members, strict=True)):
                outcome = accepted.get(i, 0)
                if not ok:
                    finished.append((False, p.key, p.length))
                elif outcome == -1:
                    # A delete with a later seq covers this copy: the store
                    # did not take effect, so do not report it as stored.
                    finished.append((False, p.key, p.length))
                elif outcome == 0:
                    if dev.failed:
                        p.tried.add(dev.slot)
                        retry.append(p)
                    else:
                        # A duplicate: another store of this key won.
                        finished.append((True, None, p.length))
                elif live.get(i, False):
                    finished.append((True, p.key, p.length))
                elif dev.failed:
                    p.tried.add(dev.slot)
                    retry.append(p)
                else:
                    # Reclaim or delete dropped it after the insert.
                    finished.append((False, p.key, p.length))
            if retry:
                self._retry_or_shed(task_id, task, retry)
            if finished and task.finish(finished):
                self._finish_store(task_id, task)

        dev.submit(IoOp(sum(spans), len(members), run, done), is_read=False)

    def _retry_or_shed(
        self, task_id: L2TaskId, task: _Task, members: list[_Plan]
    ) -> None:
        """Resubmit objects whose device could not take them, one by one."""
        shed = []
        for p in members:
            nxt = next(
                (
                    s
                    for s in _candidate_order(self._perm, p.base, p.slot, self._width)
                    if s not in p.tried and not self._devices[s].failed
                ),
                None,
            )
            if nxt is None:
                shed.append((False, p.key, p.length))
            else:
                self._submit_write(task_id, task, nxt, [p])
        if shed:
            # Every device is full or failed: drop the write, as a cache may;
            # the next request recomputes it.
            self._reclaim_wakeup.set()
            with self._lock:
                self._stats["shed"] += len(shed)
            if task.finish(shed):
                self._finish_store(task_id, task)

    def _target(self, key: ObjectKey, ident: bytes, length: int) -> tuple[int, int]:
        """Return ``(base, window slot)`` of an object's placement.

        The device is ``perm[(base + slot) % N]``. Called with ``_lock`` held.
        """
        n = len(self._devices)
        w = self._width
        if self._cfg.placement == "hash":
            return int.from_bytes(ident[:8], "little") % n, 0
        u_max = max(1, math.ceil(self._cfg.stripe_unit_target_bytes / max(1, length)))
        hint = self._hints.pop(ident, None)
        if hint is not None and hint.expires >= time.monotonic():
            self._stats["hint_hits"] += 1
            return hint.base, stripe_slot(hint.rank, hint.ranks, hint.pos, u_max, w)
        # No lookup told us the chain position. Hash the chunk so all of its
        # ranks agree without coordination, and put each rank on its own
        # device.
        self._stats["hint_misses"] += 1
        return xxhash.xxh3_64_intdigest(key.chunk_hash) % n, _local_rank(
            key.kv_rank
        ) % w

    def _insert_batch(self, entries: list[tuple]) -> list[bool]:
        """Index a finished run's objects under one lock acquisition."""
        # 1 = accepted, 0 = duplicate, -1 = invalidated by a later delete.
        accepted: list[int] = []
        keys_acc: list[ObjectKey] = []
        sizes_acc: list[int] = []
        with self._lock:
            if entries and self._devices[entries[0][2]].failed:
                # The device failed while this write was in flight. Its
                # entries were just dropped; do not index them again.
                return [0] * len(entries)
            for key, ident, slot, seg, off, length, gang, epoch, seq in entries:
                if ident in self._index:
                    accepted.append(0)
                    continue
                if self._deleted.get(ident, -1) >= seq:
                    accepted.append(-1)
                    continue
                self._index[ident] = _Entry(
                    key, slot, seg, off, length, gang, epoch=epoch, seq=seq
                )
                segstate = self._devices[slot].segments[seg]
                segstate.objects.add(ident)
                if segstate.min_seq == 0 or seq < segstate.min_seq:
                    segstate.min_seq = seq
                if seq > segstate.max_seq:
                    segstate.max_seq = seq
                self._gangs.setdefault(gang, set()).add(ident)
                keys_acc.append(key)
                sizes_acc.append(length)
                accepted.append(1)
            if keys_acc:
                # Charge the whole run once, while the entries are visible
                # under the same lock: a later drop subtracts recorded bytes.
                self._record_stored_bytes(keys_acc, sizes_acc)
        return accepted

    def _finish_store(self, task_id: L2TaskId, task: _Task) -> None:
        if task.keys:
            # Bytes were charged at insert; only publish the event here.
            self._safely(self._publish_keys_stored, task.keys, task.sizes)
        with self._lock:
            self._inflight.pop(task_id, None)
            self._inflight_cv.notify_all()
            self._stats["stored"] += len(task.keys)
            if not task.ok:
                self._stats["store_failures"] += 1
            self._store_results[task_id] = L2StoreResult(task.ok, task.bytes)
        self._store_efd.notify()

    @staticmethod
    def _safely(notify, *args) -> None:
        """Run a listener notification; a failing listener never loses a result."""
        try:
            notify(*args)
        except Exception:
            logger.exception("kvlog: an L2 listener failed")

    def pop_completed_store_tasks(self) -> dict[L2TaskId, L2StoreResult]:
        with self._lock:
            done, self._store_results = self._store_results, {}
        return done

    # ------------------------------------------------------------------
    # Lookup and lock
    # ------------------------------------------------------------------

    def submit_lookup_and_lock_task(
        self,
        keys: list[ObjectKey],
        group_layout_descs: dict[int, MemoryLayoutDesc],
    ) -> L2TaskId:
        task_id = self._new_task_id()
        bitmap = Bitmap(len(keys))
        idents = [_ident(k)[0] for k in keys]
        with self._lock:
            for i, ident in enumerate(idents):
                entry = self._index.get(ident)
                if entry is not None:
                    entry.locks += 1
                    bitmap.set(i)
            if self._cfg.placement == "psp":
                self._record_hints(keys, idents)
            self._lookup_results[task_id] = bitmap
        self._lookup_efd.notify()
        return task_id

    def _record_hints(self, keys: list[ObjectKey], idents: list[bytes]) -> None:
        """Remember chain position and base for keys the store will bring.

        The prefetch controller sends one row per (object group, kv rank),
        each in chunk order (``GroupedObjectKeys``), so a key's position in
        its row is its chunk index whatever order the rows come in. A chunk
        hash fixes its position in the chain, so a hint never goes stale;
        the TTL only bounds memory. Called with ``_lock`` held.
        """
        n = len(self._devices)
        w = self._width
        chains: dict[tuple, dict[int, list[int]]] = {}
        for i, k in enumerate(keys):
            chain = (
                k.model_name,
                _world_size(k.kv_rank),
                k.object_group_id,
                k.cache_salt,
            )
            chains.setdefault(chain, {}).setdefault(k.kv_rank, []).append(i)
        expires = time.monotonic() + self._cfg.chain_hint_ttl_sec
        for chain, rows in chains.items():
            ranks = chain[1]  # world size of this chain
            ordered = [rows[r] for r in sorted(rows)]
            if len(ordered) != ranks or w < ranks:
                # A suffix lookup (the engine already holds the prefix) or
                # a window narrower than one TP group cannot infer chain
                # positions; use hash placement instead of a wrong hint.
                self._stats["psp_fallbacks"] += 1
                continue
            base = None
            for rank, row in enumerate(ordered):
                for pos, i in enumerate(row):
                    entry = self._index.get(idents[i])
                    if entry is None:
                        continue
                    u_max = max(
                        1, math.ceil(self._cfg.stripe_unit_target_bytes / entry.length)
                    )
                    p = self._slot_pos[entry.dev]
                    base = (p - stripe_slot(rank, ranks, pos, u_max, w)) % n
                    break
                if base is not None:
                    break
            if base is None:
                base = xxhash.xxh3_64_intdigest(keys[ordered[0][0]].chunk_hash) % n
            for rank, row in enumerate(ordered):
                for pos, i in enumerate(row):
                    if idents[i] in self._index:
                        continue
                    self._hints[idents[i]] = _Hint(base, pos, ranks, rank, expires)
                    self._hints.move_to_end(idents[i])
        while len(self._hints) > self._cfg.chain_hint_max:
            self._hints.popitem(last=False)

    def query_lookup_and_lock_result(self, task_id: L2TaskId) -> Bitmap | None:
        with self._lock:
            return self._lookup_results.pop(task_id, None)

    def submit_unlock(self, keys: list[ObjectKey]) -> None:
        idents = [_ident(k)[0] for k in keys]
        with self._lock:
            for ident in idents:
                entry = self._index.get(ident)
                if entry is not None and entry.locks > 0:
                    entry.locks -= 1

    # ------------------------------------------------------------------
    # Load
    # ------------------------------------------------------------------

    def submit_load_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        task_id = self._new_task_id()
        bitmap = Bitmap(len(keys))
        idents = [_ident(k)[0] for k in keys]
        reads = []
        pos: dict[tuple, int] = {}
        with self._lock:
            for i, (key, ident, obj) in enumerate(
                zip(keys, idents, objects, strict=True)
            ):
                # Chain position: the key's index within its row.
                row = (key.kv_rank, key.object_group_id, key.model_name, key.cache_salt)
                j = pos.get(row, 0)
                pos[row] = j + 1
                entry = self._index.get(ident)
                if entry is None or obj.get_size() < entry.length:
                    continue
                reads.append(
                    (
                        entry.dev,
                        entry.seg,
                        entry.off,
                        j,
                        i,
                        entry.key,
                        ident,
                        obj,
                        entry.length,
                        not entry.verified,
                        entry.epoch,
                    )
                )
        task = _Task(len(reads), bitmap)
        if not reads:
            self._finish_load(task_id, task, [])
            return task_id
        loaded: list[bytes] = []
        for dev, seg, off, items, meta in self._read_runs(reads):
            abs_off = dev.segment_offset(seg) + off

            state: dict = {}

            def run(dev=dev, abs_off=abs_off, items=items, state=state):
                results, io_failed = dev.read_run(abs_off, items)
                state["io_failed"] = io_failed
                return results, io_failed

            def done(results, dev=dev, meta=meta, state=state):
                finished = []
                good = []
                bad = []
                for ok, (
                    i,
                    key,
                    ident,
                    length,
                    checked,
                    slot,
                    seg,
                    off,
                    epoch,
                ) in zip(results, meta, strict=True):
                    if ok:
                        bitmap.set(i)
                        good.append((ident, checked))
                    elif (checked or self._cfg.verify_payload_on_read) and state.get(
                        "io_failed"
                    ) is False:
                        # The data came back but failed its check: torn or
                        # corrupt. An I/O error proves nothing, so keep it.
                        bad.append((ident, slot, seg, off, epoch))
                    finished.append((ok, key, length))
                with task.lock:
                    loaded.extend(good)
                if bad:
                    self._drop_unverified(bad)
                self._check_device(dev)
                if task.finish(finished):
                    self._finish_load(task_id, task, loaded)

            nbytes = sum(object_span(it.length, self._cfg.align_bytes) for it in items)
            dev.submit(IoOp(nbytes, len(items), run, done), is_read=True)
        return task_id

    def _read_runs(self, reads: list) -> list[tuple]:
        """Group a task's reads into runs of objects contiguous on a device.

        Runs are returned shallowest chunk first, so each device finishes
        the front of every prefix before its tail.
        """
        align = self._cfg.align_bytes
        runs: list[list] = []
        run_bytes = 0
        for r in sorted(reads, key=lambda r: (r[0], r[1], r[2])):
            slot, seg, off, j, i, key, ident, obj, length, _, epoch = r
            span = object_span(length, align)
            if runs:
                last = runs[-1]
                pslot, pseg, poff = last[-1][0], last[-1][1], last[-1][2]
                plen = last[-1][8]
                if (
                    pslot == slot
                    and pseg == seg
                    and poff + object_span(plen, align) == off
                    and len(last) < MAX_RUN_OBJECTS
                    and run_bytes + span <= self._run_cap
                ):
                    last.append(r)
                    run_bytes += span
                    continue
            runs.append([r])
            run_bytes = span
        runs.sort(key=lambda run: min(x[3] for x in run))
        out = []
        for run in runs:
            dev = self._devices[run[0][0]]
            items = []
            for x in run:
                ptr = buffer_address(x[7])
                main, tail = _alignment_plan(x[8], ptr, align)
                items.append(
                    RunItem(
                        payload=x[7].byte_array.cast("B"),
                        length=x[8],
                        ptr=ptr,
                        ident=x[6],
                        verify=x[9],
                        main=main,
                        tail=tail,
                    )
                )
            meta = []
            obj_off = run[0][2]
            for x in run:
                meta.append(
                    (x[4], x[5], x[6], x[8], x[9], x[0], x[1], obj_off, x[10])
                )
                obj_off += object_span(x[8], align)
            out.append((dev, run[0][1], run[0][2], items, meta))
        return out

    def _finish_load(
        self, task_id: L2TaskId, task: _Task, loaded: list[tuple[bytes, bool]]
    ) -> None:
        now = time.monotonic()
        with self._lock:
            for ident, checked in loaded:
                entry = self._index.get(ident)
                if entry is not None:
                    entry.hits += 1
                    entry.last_hit = now
                    if checked:
                        entry.verified = True
            self._stats["loaded"] += len(task.keys)
            if not task.ok:
                self._stats["load_failures"] += 1
            self._load_results[task_id] = task.bitmap
        if task.keys:
            self._safely(self._notify_keys_accessed, task.keys)
        self._load_efd.notify()

    def query_load_result(self, task_id: L2TaskId) -> Bitmap | None:
        with self._lock:
            return self._load_results.pop(task_id, None)

    def submit_touch(self, keys: list[ObjectKey]) -> None:
        idents = [_ident(k)[0] for k in keys]
        now = time.monotonic()
        touched = []
        with self._lock:
            for ident in idents:
                entry = self._index.get(ident)
                if entry is not None:
                    entry.hits += 1
                    entry.last_hit = now
                    touched.append(entry.key)
        if touched:
            self._notify_keys_accessed(touched)

    # ------------------------------------------------------------------
    # Delete, reclaim, failure
    # ------------------------------------------------------------------

    def delete(self, keys: list[ObjectKey]) -> None:
        """Forget ``keys`` durably: write tombstones, then drop the entries.

        A locked or newer copy is left alone (the controller may retry).
        Earlier-seq stores are allowed to land first (bounded by
        delete_wait_ms) so no stale copy can be written after the tombstone.
        Tombstones go to every healthy device, so each device's own
        oldest-sealed barrier protects that device's older copies. The
        caller is told only after the tombstones are on media.
        """
        if not keys:
            return
        idents = [_ident(k)[0] for k in keys]
        deadline = time.monotonic() + self._cfg.delete_wait_ms / 1000
        with self._inflight_cv:
            delete_seq = self._new_seq()
            targets = set(idents)
            while True:
                blocking = [
                    seq
                    for seq, ids in self._inflight.values()
                    if seq < delete_seq and (ids & targets)
                ]
                if not blocking:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return  # give up; the controller may retry
                self._inflight_cv.wait(remaining)
            active = []
            saved: dict[bytes, _Entry] = {}
            for ident in idents:
                entry = self._index.get(ident)
                if entry is not None and (entry.locks > 0 or entry.seq >= delete_seq):
                    continue  # locked, or a newer store already won
                active.append(ident)
                if entry is not None:
                    saved[ident] = entry
            if not active:
                return
            previous = {i: self._deleted.get(i) for i in active}
            for ident in active:
                self._deleted[ident] = delete_seq
            dropped = self._drop_locked(list(saved), with_gang=False)

        healthy = [d for d in self._devices if not d.failed]
        max_per_run = max(
            1,
            min(
                4096,
                (self._cfg.segment_bytes - SEGMENT_HEADER_BYTES) // TOMBSTONE_BYTES,
            ),
        )
        # Reserve all tombstone space first; if any device cannot take its
        # share, abort before writing a single tombstone.
        placements = []
        ok = bool(healthy)
        for dev in healthy:
            for start in range(0, len(active), max_per_run):
                chunk = active[start : start + max_per_run]
                try:
                    placed = dev.allocate(
                        TOMBSTONE_BYTES * len(chunk),
                        self._new_epoch,
                        deletes=len(chunk),
                    )
                except OSError:
                    placed = None
                if placed is None:
                    ok = False
                    break
                placements.append((dev, *placed, chunk))
            if not ok:
                break
        if not ok:
            for dev, seg, _off, _epoch, _chunk in placements:
                dev.write_done(seg)
            self._delete_rollback(previous, saved, delete_seq)
            return

        written = 0
        for dev, seg, off, epoch, chunk in placements:
            try:
                wrote = dev.write_deletes(
                    dev.segment_offset(seg) + off,
                    [(ident, delete_seq) for ident in chunk],
                    epoch,
                )
            except OSError:
                wrote = False
            finally:
                dev.write_done(seg)
            if wrote:
                written += 1
                with self._lock:
                    segstate = dev.segments[seg]
                    if segstate.min_seq == 0 or delete_seq < segstate.min_seq:
                        segstate.min_seq = delete_seq
                    if delete_seq > segstate.max_seq:
                        segstate.max_seq = delete_seq
                    if delete_seq > segstate.delete_seq_max:
                        segstate.delete_seq_max = delete_seq
            else:
                # This device cannot record the delete; fail it. Other
                # devices' tombstones still outrank its remaining copies.
                self._fail_device(dev)
        if written == 0:
            self._delete_rollback(previous, saved, delete_seq)
            return

        with self._lock:
            self._stats["deleted_tombstoned"] += len(active) * written
            self._stats["tombstone_bytes"] += TOMBSTONE_BYTES * len(active) * written
        self._notify_dropped(dropped)

    def _delete_rollback(
        self,
        previous: dict[bytes, int | None],
        saved: dict[bytes, _Entry],
        delete_seq: int,
    ) -> None:
        """Undo a failed delete without touching byte accounting."""
        with self._lock:
            for ident, old in previous.items():
                if old is None:
                    self._deleted.pop(ident, None)
                else:
                    self._deleted[ident] = old
            self._stats["delete_io_errors"] += 1
            for ident, entry in saved.items():
                if ident in self._index:
                    continue
                dev = self._devices[entry.dev]
                if not isinstance(dev, DeviceLog) or dev.failed:
                    continue
                segstate = dev.segments[entry.seg]
                if segstate.epoch != entry.epoch or segstate.state == FREE:
                    continue
                self._index[ident] = entry
                segstate.objects.add(ident)
                self._gangs.setdefault(entry.gang, set()).add(ident)

    def _drop_locked(
        self, idents: list[bytes], with_gang: bool, blocked: list[bool] | None = None
    ) -> list[tuple[ObjectKey, int]]:
        """Remove unlocked entries (and, optionally, their whole chunk).

        With ``with_gang``, a gang is dropped only when every member is
        unlocked: if any sibling is locked, the whole gang is skipped and
        ``blocked[0]`` is set, so a chunk is never left half present.
        """
        dropped = []
        todo = list(idents)
        seen: set[bytes] = set()
        while todo:
            ident = todo.pop()
            if ident in seen:
                continue
            seen.add(ident)
            entry = self._index.get(ident)
            if entry is None:
                continue
            members = self._gangs.get(entry.gang) if with_gang else None
            if with_gang:
                if members and any(
                    self._index[m].locks for m in members if m in self._index
                ):
                    if blocked is not None:
                        blocked[0] = True
                    continue
            elif entry.locks > 0:
                continue
            del self._index[ident]
            self._devices[entry.dev].segments[entry.seg].objects.discard(ident)
            if members is not None:
                members.discard(ident)
                if with_gang and members:
                    self._stats["gang_drops"] += len(members)
                    todo.extend(members)
                if not members:
                    del self._gangs[entry.gang]
            dropped.append((entry.key, entry.length))
        return dropped

    def _drop_unverified(self, bad: list[tuple[bytes, int, int, int, int]]) -> None:
        """Forget recovered objects whose payload failed its first check.

        ``bad`` carries ``(ident, slot, seg, off, epoch)`` of the copy that
        was read. A newer copy may have been stored at the same location
        after the segment was reused, so drop only if the index still points
        at that exact copy.
        """
        idents = []
        with self._lock:
            for ident, slot, seg, off, epoch in bad:
                entry = self._index.get(ident)
                if (
                    entry is None
                    or entry.dev != slot
                    or entry.seg != seg
                    or entry.off != off
                    or entry.epoch != epoch
                ):
                    continue
                # The whole chunk is unusable: release every member's locks
                # so the gang goes together.
                for member in self._gangs.get(entry.gang, ()):
                    self._index[member].locks = 0
                idents.append(ident)
            dropped = self._drop_locked(idents, with_gang=True)
            self._stats["torn_dropped"] += len(dropped)
        self._notify_dropped(dropped)

    def _notify_dropped(self, dropped: list[tuple[ObjectKey, int]]) -> None:
        if dropped:
            self._safely(
                self._notify_keys_deleted,
                [k for k, _ in dropped],
                [s for _, s in dropped],
            )

    def _reclaim_loop(self) -> None:
        while not self._stopping.is_set():
            self._reclaim_wakeup.wait(0.05)
            self._reclaim_wakeup.clear()
            for dev in self._devices:
                if dev.failed or dev.free_fraction() >= self._cfg.reclaim_low_watermark:
                    continue
                busy: set[int] = set()
                while (
                    not self._stopping.is_set()
                    and dev.free_fraction() < self._cfg.reclaim_high_watermark
                ):
                    seg = dev.oldest_sealed(busy)
                    if seg is None:
                        break
                    # A tombstone segment can be reclaimed only when no
                    # record older than its delete seq exists on any device
                    # (a failed device's media included). Otherwise erasing
                    # the last delete record would let the key reappear.
                    if dev.segments[seg].deletes and not self._tombstone_segment_safe(
                        dev, seg
                    ):
                        busy.add(seg)
                        continue
                    if not self._reclaim_segment(dev, seg):
                        busy.add(seg)

    def _tombstone_segment_safe(self, target: DeviceLog, seg: int) -> bool:
        """Whether a tombstone segment can be reclaimed without resurrection."""
        need = target.segments[seg].delete_seq_max
        if not need:
            return True
        with self._lock:
            for other in self._devices:
                if not isinstance(other, DeviceLog):
                    continue
                for i, state in enumerate(other.segments):
                    if other is target and i == seg:
                        continue
                    if state.state == FREE or state.min_seq == 0:
                        continue
                    if state.min_seq < need:
                        return False
        return True

    def _reclaim_segment(self, dev: DeviceLog, seg: int) -> bool:
        """Drop every object of ``seg``; ``False`` if it must be retried."""
        deadline = time.monotonic() + self._cfg.reclaim_lock_wait_ms / 1000
        dropped_all: list[tuple[ObjectKey, int]] = []
        while True:
            with self._lock:
                objects = list(dev.segments[seg].objects)
                blocked = [False]
                dropped = self._drop_locked(
                    objects, with_gang=True, blocked=blocked
                )
                dropped_all.extend(dropped)
                self._stats["reclaimed_objects"] += len(dropped)
                if not blocked[0]:
                    break
            if time.monotonic() >= deadline:
                # Objects already removed from the index must still be
                # announced; the segment stays sealed for a later retry.
                self._notify_dropped(dropped_all)
                return False
            time.sleep(0.005)
        self._notify_dropped(dropped_all)
        if not dev.release(seg):
            # The segment is not allocatable again. A persistent
            # invalidation failure must retire the device; the ordinary
            # error streak is reset by successful data I/O.
            if dev.release_failures >= self._cfg.fail_threshold:
                self._fail_device(dev)
            return False
        self._stats["reclaimed_segments"] += 1
        return True

    def _check_device(self, dev: DeviceLog) -> None:
        if dev.failed or dev.consecutive_errors < self._cfg.fail_threshold:
            return
        self._fail_device(dev)

    def _fail_device(self, dev: DeviceLog) -> None:
        if dev.failed:
            return
        logger.error("kvlog: failing %s after repeated I/O errors", dev.path)
        with dev.lock:
            dev.failed = True
        with self._lock:
            mine = [i for i, e in self._index.items() if e.dev == dev.slot]
            # Release the locks of the whole gang, not just this device's
            # members, so the cascade can drop locked siblings too; a chunk
            # must never survive half present.
            family = set(mine)
            for i in mine:
                family.update(self._gangs.get(self._index[i].gang, ()))
            for i in family:
                entry = self._index.get(i)
                if entry is not None:
                    entry.locks = 0
            dropped = self._drop_locked(mine, with_gang=True)
        self._notify_dropped(dropped)

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------

    def _recover(self) -> None:
        def scan(dev):
            try:
                return dev.scan()
            except OSError as e:
                logger.error(
                    "kvlog: cannot scan %s, marking it failed: %s", dev.path, e
                )
                dev.close()
                return None

        with ThreadPoolExecutor(max_workers=len(self._devices)) as pool:
            scans = list(pool.map(scan, self._devices))
        for i, (dev, found) in enumerate(zip(self._devices, scans, strict=True)):
            if found is None:
                self._devices[i] = _FailedDevice(dev.slot, dev.path)
        # Newest record wins per identity: an object or a tombstone. A
        # tombstone as the winner means the key stays deleted after restart;
        # a re-store with a later seq wins over the tombstone.
        best: dict[bytes, tuple[int, int, int, int, int, ObjectHeader]] = {}
        for dev, found in zip(self._devices, scans, strict=True):
            if found is None:
                continue
            max_clock, segments = found
            self._clock = max(self._clock, max_clock)
            for seg, epoch, records in segments:
                for off, header in records:
                    prev = best.get(header.ident)
                    if prev is None or prev[0] < header.seq:
                        best[header.ident] = (
                            header.seq,
                            dev.slot,
                            seg,
                            epoch,
                            off,
                            header,
                        )
        recovered: list[tuple[ObjectKey, int]] = []
        for ident, (seq, slot, seg, epoch, off, header) in best.items():
            if header.is_delete:
                continue
            try:
                key = decode_storage_key(header.storage_key.decode())
            except ValueError:
                continue
            self._index[ident] = _Entry(
                key,
                slot,
                seg,
                off,
                header.payload_len,
                header.gang,
                verified=False,
                epoch=epoch,
                seq=seq,
            )
            self._devices[slot].segments[seg].objects.add(ident)
            self._gangs.setdefault(header.gang, set()).add(ident)
            recovered.append((key, header.payload_len))
        if recovered:
            # No listener exists yet; this fills the byte accounting.
            # ``register_listener`` replays the keys to each listener.
            self._notify_keys_stored(
                [k for k, _ in recovered], [s for _, s in recovered]
            )

    # ------------------------------------------------------------------
    # Misc
    # ------------------------------------------------------------------

    def _new_task_id(self) -> L2TaskId:
        with self._lock:
            task_id = self._next_task_id
            self._next_task_id += 1
            return task_id

    def _new_epoch(self) -> int:
        # Its own lock: callers hold a device lock, which must not nest
        # under the adapter lock.
        with self._epoch_lock:
            self._clock += 1
            return self._clock

    def _new_seq(self) -> int:
        with self._epoch_lock:
            self._clock += 1
            return self._clock

    def get_memory_tags(self) -> MemoryTags:
        return MemoryTags(MemorySegment.STORAGE, MemoryResidency.LOCAL)

    @property
    def supports_global_eviction(self) -> bool:
        """kvlog evicts whole segments itself, so the controller must not."""
        return False

    def list_l2_keys(
        self,
        model_name: Optional[str] = None,
        page_size: int = 500,
        cursor: Optional[str] = None,
    ) -> KeyListPage:
        """List resident keys, paginated. The cursor is a stable offset.

        The page is a snapshot of the index order; concurrent stores and
        reclaims may shift later pages, as with any cache inventory.
        """
        if page_size <= 0:
            raise ValueError(f"page_size must be positive (got {page_size})")
        offset = 0
        if cursor is not None:
            try:
                offset = int(cursor)
            except (TypeError, ValueError):
                raise ValueError(f"malformed cursor: {cursor!r}") from None
            if offset < 0:
                raise ValueError(f"malformed cursor: {cursor!r}")
        with self._lock:
            items = [
                (entry.key, entry.length)
                for entry in self._index.values()
                if model_name is None or entry.key.model_name == model_name
            ]
        page = items[offset : offset + page_size]
        next_token = (
            str(offset + page_size) if offset + page_size < len(items) else None
        )
        return KeyListPage(
            entries=tuple(
                KeyEntry(key=key.to_encoded_object_key(), size_bytes=size)
                for key, size in page
            ),
            next_page_token=next_token,
        )

    def report_status(self) -> dict:
        with self._lock:
            stats = dict(self._stats)
            objects = len(self._index)
            hints = len(self._hints)
        usage = self.get_usage()
        devices = []
        for dev in self._devices:
            reads, writes = dev.queued()
            devices.append(
                {
                    "path": dev.path,
                    "failed": dev.failed,
                    "free_fraction": round(dev.free_fraction(), 4),
                    "queued_reads": reads,
                    "queued_writes": writes,
                    "bytes_written": dev.bytes_written,
                    "bytes_read": dev.bytes_read,
                }
            )
        return {
            "is_healthy": any(not d["failed"] for d in devices),
            "type": "kvlog",
            "placement": self._cfg.placement,
            "stripe_width": self._width,
            "objects": objects,
            "chain_hints": hints,
            "bytes_used": usage.total_bytes_used,
            "capacity_bytes": usage.total_capacity_bytes,
            "stats": stats,
            "devices": devices,
        }

    def close(self) -> None:
        self._stopping.set()
        self._reclaim_wakeup.set()
        self._reclaimer.join()
        for dev in self._devices:
            dev.close()
        self._store_efd.close()
        self._lookup_efd.close()
        self._load_efd.close()
