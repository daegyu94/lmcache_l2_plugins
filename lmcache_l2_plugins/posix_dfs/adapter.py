# SPDX-License-Identifier: Apache-2.0
"""
LMCache L2 adapter plugin for one shared namespace on a POSIX distributed
filesystem.

Every LMCache MP server owns one pool under ``root`` and is its only writer
(``pool.py``). Objects are validated on every load, so a race, torn write or
zombie write becomes a miss, never wrong bytes (barring a 2^-32 CRC match).
The design is in
``docs/design/posix_dfs/shared-l2.md``.
"""

# Future
from __future__ import annotations

# Standard
from concurrent.futures import Future, ThreadPoolExecutor, wait
from typing import TYPE_CHECKING, Any, Callable, Optional
import logging
import re
import threading
import time

if TYPE_CHECKING:
    from lmcache.v1.distributed.internal_api import (
        L1MemoryDesc,
        L2AdapterListener,
    )
    from lmcache.v1.memory_management import MemoryObj

# Third Party
from lmcache.lmcache_native import Bitmap
from lmcache.v1.distributed.api import (
    KeyEntry,
    KeyListPage,
    MemoryLayoutDesc,
    MemoryResidency,
    MemorySegment,
    MemoryTags,
    ObjectKey,
)
from lmcache.v1.distributed.internal_api import L2StoreResult
from lmcache.v1.distributed.key_codec import decode_storage_key, encode_storage_key
from lmcache.v1.distributed.l2_adapters.base import L2AdapterInterface, L2TaskId
from lmcache.v1.distributed.l2_adapters.config import L2AdapterConfigBase
from lmcache.v1.platform import create_event_notifier

# LMCache #6781 (c4bab3479, first released in v0.5.9rc1) moved logging to
# lmcache.v1.common.logging; the releases before it, which the >=0.5.7 pin
# allows, only have lmcache.logging.
try:
    # Third Party
    from lmcache.v1.common.logging import init_logger
except ImportError:
    # Third Party
    from lmcache.logging import init_logger

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.peers import PeerSet, register_pool
from lmcache_l2_plugins.posix_dfs.pool import OwnerPool
from lmcache_l2_plugins.posix_dfs.segment import SegmentPeers, SegmentPool

# One handler for the package; pool.py and peers.py log through children.
init_logger("lmcache_l2_plugins.posix_dfs")
logger = logging.getLogger(__name__)

_POOL_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")
_MIN_L1_ALIGN = 4096


def _hash(key: ObjectKey) -> bytes:
    return fmt.key_hash(encode_storage_key(key))


def _layout(value: Any) -> str:
    if value not in ("extent", "segment"):
        raise ValueError("layout must be 'extent' or 'segment'")
    return value


def _positive(d: dict, name: str, default: Any, kind: type) -> Any:
    value = d.get(name, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ValueError("%s must be a positive number" % name)
    if kind is int and value != int(value):
        raise ValueError("%s must be an integer" % name)
    return kind(value)


class PosixDfsL2AdapterConfig(L2AdapterConfigBase):
    """Config for the posix_dfs L2 adapter; ``help()`` lists the fields."""

    def __init__(
        self,
        root: str,
        pool_id: str,
        capacity_gb: float,
        slab_mb: int = 1024,
        nfiles: int = 8,
        align_kb: int = 4,
        grace_s: float = 5.0,
        lease_s: float = 90.0,
        refresh_ms: int = 200,
        num_workers: int = 4,
        layout: str = "extent",
        segment_mb: int = 1024,
        visibility_ms: int = 500,
        verify: bool = False,
    ) -> None:
        super().__init__()
        self.layout = layout
        self.segment_mb = segment_mb
        self.visibility_ms = visibility_ms
        self.verify = verify
        self.root = root
        self.pool_id = pool_id
        self.capacity_gb = capacity_gb
        self.slab_mb = slab_mb
        self.nfiles = nfiles
        self.align_kb = align_kb
        self.grace_s = grace_s
        self.lease_s = lease_s
        self.refresh_ms = refresh_ms
        self.num_workers = num_workers

    @classmethod
    def from_dict(cls, d: dict) -> "PosixDfsL2AdapterConfig":
        """Parse and validate the adapter's JSON fields.

        Raises:
            ValueError: A field is missing or invalid.
        """
        root = d.get("root")
        if not isinstance(root, str) or not root:
            raise ValueError("root must be a non-empty path")
        pool_id = d.get("pool_id")
        if not isinstance(pool_id, str) or not _POOL_ID.fullmatch(pool_id):
            raise ValueError(
                "pool_id is required: 1-63 characters of [A-Za-z0-9._-], "
                "unique in the namespace"
            )
        if "capacity_gb" not in d:
            raise ValueError("capacity_gb is required")
        align_kb = _positive(d, "align_kb", 4, int)
        slab_mb = _positive(d, "slab_mb", 1024, int)
        if align_kb % 4 or (slab_mb << 10) % align_kb:
            raise ValueError(
                "align_kb must be a multiple of 4 that divides slab_mb x 1024"
            )
        return cls(
            root=root,
            pool_id=pool_id,
            capacity_gb=_positive(d, "capacity_gb", None, float),
            slab_mb=slab_mb,
            nfiles=_positive(d, "nfiles", 8, int),
            align_kb=align_kb,
            grace_s=_positive(d, "grace_s", 5.0, float),
            lease_s=_positive(d, "lease_s", 90.0, float),
            refresh_ms=_positive(d, "refresh_ms", 200, int),
            num_workers=_positive(d, "num_workers", 4, int),
            layout=_layout(d.get("layout", "extent")),
            segment_mb=_positive(d, "segment_mb", 1024, int),
            visibility_ms=_positive(d, "visibility_ms", 500, int),
            verify=bool(d.get("verify", False)),
        )

    @classmethod
    def help(cls) -> str:
        """Return the field list shown by ``--l2-adapter`` help."""
        return (
            "posix_dfs L2 adapter config fields:\n"
            "- root (str): namespace directory on the shared filesystem "
            "(required)\n"
            "- pool_id (str): this server's pool name, unique in the "
            "namespace (required)\n"
            "- capacity_gb (float): pool capacity in GiB (required)\n"
            "- slab_mb (int): slab size in MiB (default 1024)\n"
            "- nfiles (int): data files per pool (default 8)\n"
            "- align_kb (int): extent alignment in KiB, a multiple of 4 that "
            "divides slab_mb x 1024; fixed when the pool is created (default 4)\n"
            "- grace_s (float): reuse quarantine in seconds (default 5)\n"
            "- lease_s (float): owner lease in seconds (default 90)\n"
            "- refresh_ms (int): peer refresh period (default 200)\n"
            "- num_workers (int): I/O threads for this pool, and as many "
            "again for loads from other pools (default 4)\n"
            "Set shared: true on the outer plugin entry when several "
            "servers mount the same root."
        )


class PosixDfsL2Adapter(L2AdapterInterface):
    """L2 adapter over a posix_dfs pool.

    Loaded through LMCache's ``plugin`` adapter type, which builds the config
    with ``PosixDfsL2AdapterConfig.from_dict(adapter_params)``.
    """

    def __init__(
        self,
        config: PosixDfsL2AdapterConfig,
        l1_memory_desc: "Optional[L1MemoryDesc]" = None,
        **_kwargs: Any,
    ) -> None:
        """Open and recover the pool, then start the I/O workers.

        Args:
            config: The adapter's fields.
            l1_memory_desc: The L1 arena; with O_DIRECT its alignment must be
                at least 4096 bytes.

        Raises:
            ValueError: The L1 alignment is too small for O_DIRECT, or the
                geometry is invalid.
            RuntimeError: The pool cannot be opened (busy, mismatched,
                corrupt, or the mount cannot fence a writer).
            OSError: The filesystem refused O_DIRECT or an I/O failed.
        """
        segment = config.layout == "segment"
        if segment:
            self._pool = SegmentPool(
                config.root,
                config.pool_id,
                capacity_bytes=int(config.capacity_gb * (1 << 30)),
                segment_bytes=config.segment_mb << 20,
                visibility_s=config.visibility_ms / 1000,
                verify=config.verify,
            )
        else:
            self._pool = OwnerPool(
                config.root,
                config.pool_id,
                capacity_bytes=int(config.capacity_gb * (1 << 30)),
                slab_bytes=config.slab_mb << 20,
                nfiles=config.nfiles,
                align_bytes=config.align_kb << 10,
                grace_s=config.grace_s,
                lease_s=config.lease_s,
            )
        if l1_memory_desc is not None and l1_memory_desc.align_bytes < _MIN_L1_ALIGN:
            self._pool.close()
            raise ValueError(
                "posix_dfs uses O_DIRECT and needs l1 align_bytes >= %d, got %d"
                % (_MIN_L1_ALIGN, l1_memory_desc.align_bytes)
            )
        try:
            register_pool(config.root, config.pool_id)
            self._peers = (SegmentPeers if segment else PeerSet)(
                config.root,
                config.pool_id,
                config.refresh_ms / 1000,
                max_reads=config.num_workers,
                on_violation=self._pool.fence,
            )
        except BaseException:
            self._pool.close()
            raise
        # A segment pool evicts by itself (whole segments), so LMCache's
        # controller gets no capacity to drive.
        super().__init__(max_capacity_bytes=0 if segment else self._pool.capacity_bytes)
        if segment:
            self._pool.on_dropped = lambda skeys, sizes: self._notify_keys_deleted(
                [decode_storage_key(s) for s in skeys], sizes
            )
        # Recovered objects are announced once both the identity is set and,
        # after an unclean takeover's wait, the pool has replayed its log.
        self._announce_lock = threading.Lock()
        self._identity_set = False
        self._announced = False
        self._pool.on_recovered = self._announce_recovered
        self._tags = MemoryTags(MemorySegment.STORAGE, MemoryResidency.LOCAL)
        self._store_efd = create_event_notifier()
        self._lookup_efd = create_event_notifier()
        self._load_efd = create_event_notifier()
        self._lock = threading.Lock()
        self._next_task_id: L2TaskId = 0
        self._completed_store: dict[L2TaskId, L2StoreResult] = {}
        self._completed_lookup: dict[L2TaskId, Bitmap] = {}
        self._completed_load: dict[L2TaskId, Bitmap] = {}
        self._misses: dict[str, int] = {}
        self._workers = ThreadPoolExecutor(
            max_workers=config.num_workers, thread_name_prefix="lmcache-posix-dfs"
        )
        # Loads that touch other pools run apart, so a hung peer cannot take
        # the threads this pool's stores and loads need.
        self._peer_workers = ThreadPoolExecutor(
            max_workers=config.num_workers, thread_name_prefix="lmcache-posix-dfs-peer"
        )
        self._tasks: set[Future] = set()  # submitted, not yet finished
        self._closed = False
        self._stuck: set[Future] = set()  # still running when close() returned
        # Serializes close() calls; not _lock, which _task_done takes.
        self._close_lock = threading.Lock()
        logger.info(
            "Created posix_dfs L2 adapter: root=%s pool_id=%s capacity=%d bytes",
            config.root,
            config.pool_id,
            self._pool.capacity_bytes,
        )

    # ------------------------------------------------------------------
    # Event fds
    # ------------------------------------------------------------------

    def get_store_event_fd(self) -> int:
        """Return the fd signalled when store tasks complete."""
        return self._store_efd.fileno()

    def get_lookup_and_lock_event_fd(self) -> int:
        """Return the fd signalled when lookup tasks complete."""
        return self._lookup_efd.fileno()

    def get_load_event_fd(self) -> int:
        """Return the fd signalled when load tasks complete."""
        return self._load_efd.fileno()

    # ------------------------------------------------------------------
    # Store
    # ------------------------------------------------------------------

    def submit_store_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        """Store objects; the task fails unless every new object is published.

        Keys already in the pool are skipped and count as stored. An object
        larger than a quarter slab fails the whole task.
        """
        return self._submit(self._workers, self._run_store, keys, objects)

    def pop_completed_store_tasks(self) -> dict[L2TaskId, L2StoreResult]:
        """Return and forget the completed store tasks."""
        with self._lock:
            done, self._completed_store = self._completed_store, {}
        return done

    # ------------------------------------------------------------------
    # Lookup and lock
    # ------------------------------------------------------------------

    def submit_lookup_and_lock_task(
        self, keys: list[ObjectKey], group_layout_descs: dict[int, MemoryLayoutDesc]
    ) -> L2TaskId:
        """Look keys up; an own hit is pinned against deletion until unlock.

        Lookups touch memory only, so they run inline: a store stuck on a
        hung mount cannot delay them. A key found only in a fresh peer pool
        is a hint: nothing is pinned, and the load validates it again.
        """
        tid = self._new_task_id()
        self._run_lookup(tid, keys)
        return tid

    def query_lookup_and_lock_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a lookup task's bitmap once, or None while it runs."""
        with self._lock:
            return self._completed_lookup.pop(task_id, None)

    def submit_unlock(self, keys: list[ObjectKey]) -> None:
        """Drop the pins taken by lookups; never fails.

        Pins are counted per key, not per request. The prefetch controller
        unlocks every key it planned, including peer hits that were never
        pinned; if this server stored the same key meanwhile, that unlock
        drops another request's pin. Bytes stay safe (own reads have the
        same G - delta check as peer reads); only the delete protection of
        the pin is advisory. Exact tracking needs request ids, which the
        interface does not carry.
        """
        for key in keys:
            self._pool.unpin(_hash(key))

    # ------------------------------------------------------------------
    # Load
    # ------------------------------------------------------------------

    def submit_load_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        """Load into ``objects``; a key loads only if it validates exactly.

        Own keys are read from this pool; others from a fresh peer that
        lists them. An own key that fails validation is a miss (and is
        deleted); there is no fallback to another copy. A task with any key
        not in this pool runs on the threads for other pools.
        """
        own = all(self._pool.lookup(_hash(k)) is not None for k in keys)
        workers = self._workers if own else self._peer_workers
        return self._submit(workers, self._run_load, keys, objects)

    def query_load_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a load task's bitmap once, or None while it runs."""
        with self._lock:
            return self._completed_load.pop(task_id, None)

    # ------------------------------------------------------------------
    # Identity, tags, listeners
    # ------------------------------------------------------------------

    def get_memory_tags(self) -> MemoryTags:
        """Return ``(STORAGE, REMOTE)`` when shared, else ``(STORAGE, LOCAL)``."""
        return self._tags

    def set_backend_identity(self, name: str, shared: bool = False) -> None:
        """Record the identity, set the tags, then account recovered objects.

        Recovered objects are counted and announced once, so their events
        carry the backend identity: here, or after an unclean takeover's wait
        if that ends later. Listeners registered later get a replay in
        ``register_listener``.
        """
        super().set_backend_identity(name, shared)
        residency = MemoryResidency.REMOTE if shared else MemoryResidency.LOCAL
        self._tags = MemoryTags(MemorySegment.STORAGE, residency)
        with self._announce_lock:
            self._identity_set = True
        self._announce_recovered()

    def register_listener(self, listener: L2AdapterListener) -> None:
        """Register ``listener`` and replay the live objects to it, oldest first."""
        super().register_listener(listener)
        keys, sizes = self._live_keys()
        if keys:
            listener.on_l2_keys_stored(keys, sizes)

    # ------------------------------------------------------------------
    # Eviction and listing
    # ------------------------------------------------------------------

    def delete(self, keys: list[ObjectKey]) -> None:
        """Delete own objects; pinned keys and other pools' keys are skipped."""
        by_hash = {_hash(k): k for k in keys}
        gone = self._pool.delete(list(by_hash))
        if gone:
            self._notify_keys_deleted(
                [by_hash[k] for k, _, _ in gone], [e.alloc for _, e, _ in gone]
            )

    def list_l2_keys(
        self,
        model_name: Optional[str] = None,
        page_size: int = 500,
        cursor: Optional[str] = None,
    ) -> KeyListPage:
        """List own objects in store order.

        Args:
            model_name: Restrict to keys of this model.
            page_size: Entries per page.
            cursor: ``next_page_token`` of the previous page.

        Raises:
            ValueError: ``page_size`` is not positive or ``cursor`` is malformed.
        """
        if page_size <= 0:
            raise ValueError("page_size must be positive (got %d)" % page_size)
        try:
            after = int(cursor) if cursor is not None else -1
        except ValueError:
            raise ValueError("malformed cursor %r" % cursor) from None
        entries: list[KeyEntry] = []
        last = None
        for _, skey, e in self._pool.live():
            if e.gen <= after:
                continue
            key = decode_storage_key(skey)
            if model_name is not None and key.model_name != model_name:
                continue
            if len(entries) == page_size:
                return KeyListPage(entries=tuple(entries), next_page_token=str(last))
            entries.append(
                KeyEntry(key=key.to_encoded_object_key(), size_bytes=e.alloc)
            )
            last = e.gen
        return KeyListPage(entries=tuple(entries), next_page_token=None)

    # ------------------------------------------------------------------
    # Status and cleanup
    # ------------------------------------------------------------------

    def report_status(self) -> dict:
        """Return health, pool metrics and misses by reason."""
        status = {**self._pool.status(), **self._peers.status()}
        with self._lock:
            misses = dict(self._misses)
        return {
            "is_healthy": status["fenced"] is None
            and not status["recovering"]
            and not self._closed
            and status["heartbeat_age_s"] < self._pool.lease_s / 2,
            "type": "posix_dfs",
            **status,
            "misses": misses,
        }

    def close(self) -> None:
        """Cancel queued tasks, close the pool (clean close), release fds.

        Running tasks get ``lease_s / 2`` to finish. Close then goes on
        either way, so a store or load stuck on a hung file cannot block it.
        If the mount is already hung when close starts, close with the
        pool's heartbeat join takes at most about ``lease_s``, plus up to
        about ``3 x refresh_ms`` for the peers. A hang that begins during
        close is not bounded: the clean-close path can block in
        ``fdatasync`` or a ``super`` read or write, ``os.close`` can block on
        FUSE, and closing the peers can wait for a refresh thread that looked
        idle.

        The first call does the cleanup; a concurrent call waits for it. A
        later call does not redo the cleanup: it raises again while a task
        the first call left running is still running, and returns once all
        of them are done (LMCache retries a close that raised). If the
        cleanup itself raised (an I/O error closing the pool), a retry
        returns without finishing it.

        Raises:
            RuntimeError: A task was still running after the wait. It may
                still read or write L1 buffers, so the caller must not free
                them (LMCache's StorageManager then leaves L1 open). Such a
                thread also delays process exit until its syscall returns.
        """
        with self._close_lock:
            with self._lock:
                first = not self._closed
                self._closed = True
            if first:
                self._workers.shutdown(wait=False, cancel_futures=True)
                self._peer_workers.shutdown(wait=False, cancel_futures=True)
                with self._lock:  # after shutdown: no task can be added any more
                    running = list(self._tasks)
                deadline = time.monotonic() + self._pool.lease_s / 2
                self._stuck = wait(running, timeout=self._pool.lease_s / 2).not_done
                self._peers.close()
                # The stores were part of that wait: the pool drains only the rest.
                self._pool.close(drain_s=max(0.0, deadline - time.monotonic()))
                self._store_efd.close()
                self._lookup_efd.close()
                self._load_efd.close()
            stuck = [f for f in self._stuck if not f.done()]
        if stuck:
            raise RuntimeError(
                "posix_dfs: %d tasks still in the filesystem at close" % len(stuck)
            )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _new_task_id(self) -> L2TaskId:
        with self._lock:
            if self._closed:
                raise RuntimeError("posix_dfs adapter is closed")
            tid = self._next_task_id
            self._next_task_id += 1
            return tid

    def _submit(
        self, workers: ThreadPoolExecutor, run: Callable[..., None], *args: Any
    ) -> L2TaskId:
        tid = self._new_task_id()
        with self._lock:  # with the add, so close() sees every submitted task
            fut = workers.submit(run, tid, *args)
            self._tasks.add(fut)
        fut.add_done_callback(self._task_done)
        return tid

    def _task_done(self, fut: Future) -> None:
        with self._lock:
            self._tasks.discard(fut)

    def _announce_recovered(self) -> None:
        """Announce the recovered objects once, when identity and index exist."""
        with self._announce_lock:
            if self._announced or not self._identity_set or self._pool.recovering:
                return
            self._announced = True
            keys, sizes = self._live_keys()
        if keys:
            self._notify_keys_stored(keys, sizes)

    def _live_keys(self) -> tuple[list[ObjectKey], list[int]]:
        live = self._pool.live()
        return [decode_storage_key(s) for _, s, _ in live], [
            e.alloc for _, _, e in live
        ]

    def _miss(self, reason: str) -> None:
        with self._lock:
            self._misses[reason] = self._misses.get(reason, 0) + 1

    def _run_store(
        self, tid: L2TaskId, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> None:
        ok = False
        nbytes = 0
        try:
            items = []
            for key, obj in zip(keys, objects, strict=True):
                skey = encode_storage_key(key)
                view = memoryview(obj.byte_array).cast("B")
                items.append(
                    (fmt.key_hash(skey), skey, view, fmt.fmt_fingerprint(obj.metadata))
                )
            stored, ok = self._pool.store(items)
            if stored:
                self._notify_keys_stored(
                    [keys[i] for i, _ in stored], [e.alloc for _, e in stored]
                )
                nbytes = sum(e.length for _, e in stored)
        except Exception:
            logger.exception("posix_dfs store task %d failed", tid)
        with self._lock:
            self._completed_store[tid] = L2StoreResult(ok, nbytes)
            if not self._closed:  # close() closes the fd once _closed is set
                self._store_efd.notify()

    def _run_lookup(self, tid: L2TaskId, keys: list[ObjectKey]) -> None:
        bitmap = Bitmap(len(keys))
        try:
            for i, key in enumerate(keys):
                khash = _hash(key)
                if self._pool.lookup(khash, pin=True) is not None:
                    bitmap.set(i)
                elif self._peers.lookup(khash):
                    bitmap.set(i)
        except Exception:
            logger.exception("posix_dfs lookup task %d failed", tid)
        with self._lock:
            self._completed_lookup[tid] = bitmap
            if not self._closed:
                self._lookup_efd.notify()

    def _run_load(
        self, tid: L2TaskId, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> None:
        bitmap = Bitmap(len(keys))
        loaded: list[ObjectKey] = []
        try:
            for i, (key, obj) in enumerate(zip(keys, objects, strict=True)):
                khash = _hash(key)
                t0 = self._pool.clock.monotonic()
                e = self._pool.lookup(khash)
                dst = memoryview(obj.byte_array).cast("B")
                fp = fmt.fmt_fingerprint(obj.metadata)
                if e is not None:
                    reason = self._pool.read(khash, e, dst, fp, t0)
                    if reason is None:
                        loaded.append(key)
                else:
                    reason = self._peers.read(khash, dst, fp)
                if reason is None:
                    bitmap.set(i)
                else:
                    self._miss(reason)
        except Exception:
            logger.exception("posix_dfs load task %d failed", tid)
        if loaded:
            self._notify_keys_accessed(loaded)
        with self._lock:
            self._completed_load[tid] = bitmap
            if not self._closed:
                self._load_efd.notify()
