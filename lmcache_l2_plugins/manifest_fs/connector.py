# SPDX-License-Identifier: Apache-2.0
"""LMCache L2 adapter over the Rust manifest_fs connector.

The Rust connector owns the pool, the peers and all I/O. Like LMCache's
native connectors it reports completions on an eventfd; with them come the
key events (stored, deleted, accessed) that this adapter turns into LMCache
usage and listener notifications.
"""

# Future
from __future__ import annotations

# Standard
from math import isfinite
from typing import TYPE_CHECKING, Any, Optional
import logging
import select
import threading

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
from lmcache.v1.platform import create_event_notifier

# First Party
from lmcache_l2_plugins.manifest_fs.adapter import ManifestFsL2AdapterConfig
from lmcache_l2_plugins.manifest_fs.layout import fmt_fingerprint

if TYPE_CHECKING:
    # Third Party
    from lmcache.v1.distributed.internal_api import L1MemoryDesc, L2AdapterListener
    from lmcache.v1.memory_management import MemoryObj

logger = logging.getLogger(__name__)

# How long close() waits for the completion thread (a listener may block it).
CLOSE_WAIT_S = 30.0

# LMCache's plugin factory finds the config class by this name.
ManifestFsNativeL2AdapterConfig = ManifestFsL2AdapterConfig


class ManifestFsNativeL2Adapter(L2AdapterInterface):
    """L2 adapter over a manifest_fs pool, with the Rust connector doing I/O.

    Loaded through LMCache's ``plugin`` adapter type. It takes the same config
    and reads and writes the same pool files as ``ManifestFsL2Adapter``.
    """

    def __init__(
        self,
        config: ManifestFsL2AdapterConfig,
        l1_memory_desc: "Optional[L1MemoryDesc]" = None,
        **_kwargs: Any,
    ) -> None:
        """Open and recover the pool, then start the completion thread.

        Raises:
            ValueError: The capacity is not finite.
            RuntimeError, OSError: The pool cannot be opened.
        """
        # First Party
        from lmcache_l2_plugins.manifest_fs._native import Connector

        if not isfinite(config.capacity_gb):
            raise ValueError("capacity_gb must be positive and finite")
        self._client = Connector(
            config.root,
            config.pool_id,
            int(config.capacity_gb * (1 << 30)),
            config.refresh_ms,
            config.open_segments,
            config.num_workers,
            config.io_threads,
            config.miss_refresh_ms,
            config.sync_log,
            config.load_priority,
        )
        efds = []
        try:
            for _ in range(3):
                efds.append(create_event_notifier())
        except BaseException:
            for efd in efds:
                efd.close()
            self._client.close()
            raise
        self._store_efd, self._lookup_efd, self._load_efd = efds
        # The pool evicts by itself; LMCache learns of drops from key events.
        super().__init__(max_capacity_bytes=0)
        self._tags = MemoryTags(MemorySegment.STORAGE, MemoryResidency.LOCAL)
        self._lock = threading.Lock()  # pending ops and completed results
        # Serializes key events with listener replay. _resident holds the own
        # objects as the events reported them, by storage key name: an
        # ObjectKey costs about 580 bytes, a name about a quarter of that.
        self._key_lock = threading.RLock()
        self._resident: dict[str, int] = dict(self._client.initial_keys())
        self._announced = False
        self._next_task_id: L2TaskId = 0
        # future id -> (op, task id, keys, submitted sizes or delete event)
        self._pending: dict[int, tuple[str, L2TaskId, list[ObjectKey], Any]] = {}
        self._completed_store: dict[L2TaskId, L2StoreResult] = {}
        self._completed_lookup: dict[L2TaskId, Bitmap] = {}
        self._completed_load: dict[L2TaskId, Bitmap] = {}
        self._stop = threading.Event()
        self._fds_closed = False
        self._demux = threading.Thread(
            target=self._demux_loop, daemon=True, name="manifest-fs-demux"
        )
        self._demux.start()
        logger.info(
            "Created manifest_fs native L2 adapter: root=%s pool_id=%s",
            config.root,
            config.pool_id,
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
    # Tasks
    # ------------------------------------------------------------------

    def submit_store_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        """Store objects; keys already in the pool count as stored."""
        views = [memoryview(obj.byte_array) for obj in objects]
        sizes = [v.nbytes for v in views]
        prints = [fmt_fingerprint(obj.metadata) for obj in objects]
        with self._lock:  # registered before its completion can be drained
            tid = self._new_task_id()
            fid = self._client.submit_batch_set_with_fingerprints(
                _names(keys), views, prints
            )
            self._pending[fid] = ("store", tid, list(keys), sizes)
        return tid

    def pop_completed_store_tasks(self) -> dict[L2TaskId, L2StoreResult]:
        """Return and forget the completed store tasks."""
        with self._lock:
            done, self._completed_store = self._completed_store, {}
        return done

    def submit_lookup_and_lock_task(
        self, keys: list[ObjectKey], group_layout_descs: dict[int, MemoryLayoutDesc]
    ) -> L2TaskId:
        """Look keys up in the own pool, then in the other pools' indexes.

        Nothing is locked: a key can still drop before its load, which then
        misses. A key found only in a peer pool is a hint the load validates.
        """
        # Answered inline, as the Python adapter does: a round trip through
        # the completion thread cost more than the lookup itself.
        hits = self._client.batch_exists(_names(keys))
        bitmap = Bitmap(len(keys))
        for i, hit in enumerate(hits):
            if hit:
                bitmap.set(i)
        with self._lock:
            if self._fds_closed:
                raise RuntimeError("manifest_fs adapter closed")
            tid = self._new_task_id()
            self._completed_lookup[tid] = bitmap
            self._lookup_efd.notify()
        return tid

    def query_lookup_and_lock_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a lookup task's bitmap once, or None while it runs."""
        with self._lock:
            return self._completed_lookup.pop(task_id, None)

    def submit_unlock(self, keys: list[ObjectKey]) -> None:
        """Do nothing: lookups take no locks."""

    def submit_load_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        """Load into ``objects``; a key loads only if it validates exactly."""
        views = [memoryview(obj.byte_array) for obj in objects]
        prints = [fmt_fingerprint(obj.metadata) for obj in objects]
        with self._lock:
            tid = self._new_task_id()
            fid = self._client.submit_batch_get_with_fingerprints(
                _names(keys), views, prints
            )
            self._pending[fid] = ("load", tid, list(keys), None)
        return tid

    def query_load_result(self, task_id: L2TaskId) -> Bitmap | None:
        """Return a load task's bitmap once, or None while it runs."""
        with self._lock:
            return self._completed_load.pop(task_id, None)

    def delete(self, keys: list[ObjectKey]) -> None:
        """Delete own objects; listeners hear of it before this returns."""
        if not keys:
            return
        done = threading.Event()
        with self._lock:
            tid = self._new_task_id()
            fid = self._client.submit_batch_delete(_names(keys))
            self._pending[fid] = ("delete", tid, list(keys), done)
        # Synchronous like the Python adapter: the caller treats a return as
        # done. Only close() ends the wait early.
        while not done.wait(1.0):
            if self._stop.is_set():
                raise RuntimeError("manifest_fs adapter closed during delete")

    # ------------------------------------------------------------------
    # Identity, tags, listeners, listing
    # ------------------------------------------------------------------

    def get_memory_tags(self) -> MemoryTags:
        """Return ``(STORAGE, REMOTE)`` when shared, else ``(STORAGE, LOCAL)``."""
        return self._tags

    def set_backend_identity(self, name: str, shared: bool = False) -> None:
        """Record the identity and tags, then account recovered objects once."""
        super().set_backend_identity(name, shared)
        residency = MemoryResidency.REMOTE if shared else MemoryResidency.LOCAL
        self._tags = MemoryTags(MemorySegment.STORAGE, residency)
        with self._key_lock:
            if self._announced:  # LMCache sets the identity once
                return
            self._announced = True
            if self._resident:  # recovered, plus what changed since
                self._notify_keys_stored(*self._resident_keys())

    def register_listener(self, listener: L2AdapterListener) -> None:
        """Register ``listener`` and replay the resident objects to it."""
        with self._key_lock:
            super().register_listener(listener)
            if self._resident:
                listener.on_l2_keys_stored(*self._resident_keys())

    def list_l2_keys(
        self,
        model_name: Optional[str] = None,
        page_size: int = 500,
        cursor: Optional[str] = None,
    ) -> KeyListPage:
        """List own objects, oldest segment first.

        Raises:
            ValueError: ``page_size`` is not positive or ``cursor`` is malformed.
        """
        if page_size <= 0:
            raise ValueError("page_size must be positive (got %d)" % page_size)
        try:
            after = tuple(int(x) for x in cursor.split(".")) if cursor else ()
        except ValueError:
            raise ValueError("malformed cursor %r" % cursor) from None
        entries: list[KeyEntry] = []
        last: tuple[int, ...] = ()
        for name, size, order in self._client.list_keys():
            if order <= after:
                continue
            key = decode_storage_key(name)
            if model_name is not None and key.model_name != model_name:
                continue
            if len(entries) == page_size:
                return KeyListPage(
                    entries=tuple(entries), next_page_token=".".join(map(str, last))
                )
            entries.append(KeyEntry(key=key.to_encoded_object_key(), size_bytes=size))
            last = order
        return KeyListPage(entries=tuple(entries), next_page_token=None)

    # ------------------------------------------------------------------
    # Status and cleanup
    # ------------------------------------------------------------------

    def report_status(self) -> dict:
        """Return health, pool metrics and misses by reason."""
        status = dict(self._client.report_status())
        status["is_healthy"] = (
            status["is_healthy"] and self._demux.is_alive() and not self._stop.is_set()
        )
        return status

    def close(self) -> None:
        """Stop the completion thread, close the connector, release the fds.

        The connector waits for running loads, which write into L1 buffers.
        """
        self._stop.set()
        self._demux.join(timeout=CLOSE_WAIT_S)
        try:
            self._client.close()
        finally:
            if self._demux.is_alive():  # stuck in a listener: leave it its fds
                logger.warning("manifest_fs completion thread still running")
            else:
                with self._lock:  # a lookup that finishes now must not signal
                    self._fds_closed = True
                self._store_efd.close()
                self._lookup_efd.close()
                self._load_efd.close()

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _new_task_id(self) -> L2TaskId:
        """Must be called under ``_lock``."""
        tid = self._next_task_id
        self._next_task_id += 1
        return tid

    def _apply(self, events: list[tuple[str, list[tuple[str, int]]]]) -> None:
        """Apply the pool's key events in commit order."""
        with self._key_lock:
            for kind, rows in events:
                if not rows:
                    continue
                if kind == "stored":
                    self._resident.update(rows)
                elif kind == "deleted":
                    for name, _ in rows:
                        self._resident.pop(name, None)
                if not self._announced:  # set_backend_identity reports the sum
                    continue
                keys = [decode_storage_key(name) for name, _ in rows]
                sizes = [size for _, size in rows]
                try:
                    if kind == "stored":
                        self._notify_keys_stored(keys, sizes)
                    elif kind == "deleted":
                        self._notify_keys_deleted(keys, sizes)
                    else:
                        self._notify_keys_accessed(keys)
                except Exception:  # a listener bug must not stop completions
                    logger.exception("manifest_fs %s listener failed", kind)

    def _resident_keys(self) -> tuple[list[ObjectKey], list[int]]:
        """The own objects for a replay; under ``_key_lock``."""
        names = list(self._resident)
        return [decode_storage_key(n) for n in names], list(self._resident.values())

    def _demux_loop(self) -> None:
        poller = select.poll()
        poller.register(self._client.event_fd(), select.POLLIN)
        while not self._stop.is_set():
            if not poller.poll(500):
                continue
            try:
                completions, events = self._client.drain_completions_with_key_events()
            except Exception:
                logger.exception("manifest_fs drain failed")
                continue
            # Listeners hear of a change before its task completes.
            try:
                self._apply(events)
            except Exception:
                logger.exception("manifest_fs key events failed")
            deletes: list[threading.Event] = []
            with self._lock:
                for fid, ok, error, results in completions:
                    entry = self._pending.pop(fid, None)
                    if entry is None:
                        logger.warning("manifest_fs: unknown completion %d", fid)
                        continue
                    op, tid, keys, extra = entry
                    if error:
                        logger.warning("manifest_fs %s failed: %s", op, error)
                    hits = list(results or ())
                    if len(hits) != len(keys):
                        hits = [False] * len(keys)
                    if op == "delete":
                        deletes.append(extra)
                    elif op == "store":
                        written = sum(s for s, w in zip(extra, hits, strict=True) if w)
                        self._completed_store[tid] = L2StoreResult(ok, written)
                        self._store_efd.notify()
                    else:
                        bitmap = Bitmap(len(keys))
                        for i, hit in enumerate(hits):
                            if hit:
                                bitmap.set(i)
                        self._completed_load[tid] = bitmap
                        self._load_efd.notify()
            for done in deletes:
                done.set()


def _names(keys: list[ObjectKey]) -> list[str]:
    return [encode_storage_key(k) for k in keys]
