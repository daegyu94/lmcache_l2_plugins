# SPDX-License-Identifier: Apache-2.0
"""kvlog L2 adapter over the Rust engine (``kvlog_native.NativeEngine``).

The engine owns the device logs, index, placement, reclaim and deletes
(``docs/design/kvlog/native-port.md``). This shell keeps the L2 API: key
encoding, eventfds, result bitmaps and listener plumbing. There is no
Python fallback: a missing ``kvlog_native`` fails at import.
"""

# Future
from __future__ import annotations

# Standard
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Optional
import functools
import select
import threading

# Third Party
from kvlog_native import NativeEngine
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
from lmcache.v1.distributed.l2_adapters.base import (
    AdapterUsage,
    L2AdapterInterface,
    L2TaskId,
)
from lmcache.v1.mp_observability.event import Event, EventType
from lmcache.v1.platform import consume_fd, create_event_notifier

# First Party
from lmcache_l2_plugins.kvlog.config import KvlogL2AdapterConfig

if TYPE_CHECKING:
    # Third Party
    from lmcache.v1.distributed.api import MemoryLayoutDesc, ObjectKey
    from lmcache.v1.distributed.internal_api import L2AdapterListener
    from lmcache.v1.memory_management import MemoryObj

logger = init_logger(__name__)

__all__ = ["KvlogNativeL2Adapter", "KvlogL2AdapterConfig"]


@functools.lru_cache(maxsize=1 << 16)
def _encode_one(key: ObjectKey) -> bytes:
    return encode_storage_key(key).encode()


def _encode(keys: list[ObjectKey]) -> list[bytes]:
    # A request encodes the same keys for lookup, load and unlock; at about
    # 4 us per key the encoding alone was ~10% of a 128-object load.
    return [_encode_one(k) for k in keys]


def _decode(keys: list[bytes]) -> list[ObjectKey]:
    return [decode_storage_key(k.decode()) for k in keys]


def _bitmap(hits: list[bool]) -> Bitmap:
    bitmap = Bitmap(len(hits))
    for i, hit in enumerate(hits):
        if hit:
            bitmap.set(i)
    return bitmap


class KvlogNativeL2Adapter(L2AdapterInterface):
    """L2 adapter that keeps KV chunks in per-device segment logs (Rust)."""

    # The plugin loader finds the config class by this name.
    config_class_name = "KvlogL2AdapterConfig"

    def __init__(self, config: KvlogL2AdapterConfig, **_kwargs: Any) -> None:
        # Eviction is the engine's own segment reclaim, so the controller's
        # global eviction stays off.
        super().__init__(max_capacity_bytes=0)
        self._cfg = config
        self._store_efd = create_event_notifier()
        self._lookup_efd = create_event_notifier()
        self._load_efd = create_event_notifier()
        # Background drops (reclaim, torn objects) signal this fd; a thread
        # dispatches their "deleted" events at once, as the Python reclaimer did.
        self._event_efd = create_event_notifier()
        self._stopping = False
        # Guards only the close() state change (and the fds it notifies).
        self._close_lock = threading.Lock()
        # Set once the event thread has closed the engine and the fds.
        self._closed = threading.Event()
        # Serializes popping results with dispatching events, so a listener
        # hears "stored" before any caller sees that task's result. Never
        # held across a blocking engine call.
        self._poll_lock = threading.RLock()
        self._lookup_results: dict[L2TaskId, Bitmap] = {}
        self._load_results: dict[L2TaskId, Bitmap] = {}
        try:
            self._engine = NativeEngine(
                config.pool_name,
                config.devices,
                capacity_bytes=config.capacity_bytes,
                format_if_empty=config.format_if_empty,
                segment_bytes=config.segment_bytes,
                align_bytes=config.align_bytes,
                use_odirect=config.use_odirect,
                placement=config.placement,
                stripe_width=config.stripe_width,
                stripe_unit_target_bytes=config.stripe_unit_target_bytes,
                io_threads_per_device=config.io_threads_per_device,
                max_inflight_bytes_per_device=config.max_inflight_bytes_per_device,
                write_age_ms=config.write_age_ms,
                reclaim_low_watermark=config.reclaim_low_watermark,
                reclaim_high_watermark=config.reclaim_high_watermark,
                reclaim_lock_wait_ms=config.reclaim_lock_wait_ms,
                chain_hint_ttl_sec=config.chain_hint_ttl_sec,
                chain_hint_max=config.chain_hint_max,
                fail_threshold=config.fail_threshold,
                delete_wait_ms=config.delete_wait_ms,
                verify_payload_on_read=config.verify_payload_on_read,
                store_efd=self._store_efd.fileno(),
                load_efd=self._load_efd.fileno(),
                event_efd=self._event_efd.fileno(),
            )
        except BaseException:
            self._close_efds()
            raise
        self._event_thread = threading.Thread(
            target=self._event_loop, name="kvlog-events", daemon=True
        )
        self._event_thread.start()

    def _event_loop(self) -> None:
        # The thread that waits on the event fd is the one that finishes
        # close(): the engine, a final drain, then the fds.
        try:
            try:
                self._dispatch_until_closed()
            except BaseException:
                # Without this loop no event is dispatched, so the adapter
                # cannot be driven: close it, as if close() were called.
                logger.exception("kvlog: the event loop failed; closing")
            finally:
                with self._close_lock:
                    self._stopping = True
                engine_closed = False
                try:
                    self._engine.close()
                    engine_closed = True
                except BaseException:
                    logger.exception("kvlog: engine close failed")
                try:
                    with self._poll_lock:
                        self._drain_events()
                except BaseException:
                    logger.exception("kvlog: the final event drain failed")
                # Engine threads that may still run after a failed close hold
                # these fd numbers; leak them rather than let a late
                # completion write to a reused fd.
                if engine_closed:
                    try:
                        with self._close_lock:
                            self._close_efds()
                    except BaseException:
                        logger.exception("kvlog: closing the event fds failed")
        finally:
            self._closed.set()

    def _dispatch_until_closed(self) -> None:
        fd = self._event_efd.fileno()
        # poll(), not select(): select() rejects an fd of 1024 or more.
        poller = select.poll()
        poller.register(fd, select.POLLIN)
        while not self._stopping:
            poller.poll()
            if self._stopping:
                return
            consume_fd(fd)
            # A listener that holds the poll lock may be closing; recheck.
            while not self._poll_lock.acquire(timeout=0.05):
                if self._stopping:
                    return
            try:
                self._drain_events()
            finally:
                self._poll_lock.release()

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
        entries = self._engine.list_keys()
        if entries:
            listener.on_l2_keys_stored(
                _decode([k for k, _ in entries]), [s for _, s in entries]
            )

    @staticmethod
    def _safely(notify, *args) -> None:
        """Run a listener notification; a failing listener never loses a result."""
        try:
            notify(*args)
        except Exception:
            logger.exception("kvlog: an L2 listener failed")

    def _publish_keys_deleted(self, keys: list[ObjectKey]) -> None:
        # The engine already uncharged the bytes; only publish here.
        for listener in self._listeners:
            listener.on_l2_keys_deleted(keys)
        self._event_bus.publish(
            Event(
                event_type=EventType.L2_KEYS_DELETED,
                metadata={
                    "keys": keys,
                    "backend": self._backend_name,
                    "shared": self._shared,
                },
            )
        )

    def _drain_events(self) -> None:
        """Dispatch the engine's queued notifications. Call with _poll_lock."""
        # Store and load events come back as the caller's own keys (the
        # engine's ``names``); only the rest still need decoding.
        for kind, keys, sizes, named in self._engine.pop_events():
            # One bad event (e.g. an undecodable key) must not lose the rest.
            try:
                if not named:
                    keys = _decode(keys)
                if kind == "stored":
                    self._safely(self._publish_keys_stored, keys, sizes)
                elif kind == "deleted":
                    self._safely(self._publish_keys_deleted, keys)
                else:
                    self._safely(self._notify_keys_accessed, keys)
            except Exception:
                logger.exception("kvlog: dropped a %s event", kind)

    # ------------------------------------------------------------------
    # Store, lookup, load
    # ------------------------------------------------------------------

    def submit_store_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        return self._engine.submit_store(
            _encode(keys), [obj.byte_array.cast("B") for obj in objects], keys
        )

    def pop_completed_store_tasks(self) -> dict[L2TaskId, L2StoreResult]:
        with self._poll_lock:
            # Results first: a result's "stored" event is queued no later
            # than the result, so the drain below always covers it.
            done = {
                tid: L2StoreResult(ok, nbytes)
                for tid, ok, nbytes in self._engine.pop_store_results()
            }
            self._drain_events()
        return done

    def submit_lookup_and_lock_task(
        self,
        keys: list[ObjectKey],
        group_layout_descs: dict[int, MemoryLayoutDesc],
    ) -> L2TaskId:
        task_id, hits = self._engine.lookup_and_lock(_encode(keys))
        with self._poll_lock:
            self._lookup_results[task_id] = _bitmap(hits)
        self._lookup_efd.notify()
        return task_id

    def query_lookup_and_lock_result(self, task_id: L2TaskId) -> Bitmap | None:
        with self._poll_lock:
            self._drain_events()
            return self._lookup_results.pop(task_id, None)

    def submit_unlock(self, keys: list[ObjectKey]) -> None:
        self._engine.unlock(_encode(keys))

    def submit_load_task(
        self, keys: list[ObjectKey], objects: list[MemoryObj]
    ) -> L2TaskId:
        return self._engine.submit_load(
            _encode(keys), [obj.byte_array.cast("B") for obj in objects], keys
        )

    def query_load_result(self, task_id: L2TaskId) -> Bitmap | None:
        with self._poll_lock:
            for tid, hits in self._engine.pop_load_results():
                self._load_results[tid] = _bitmap(hits)
            self._drain_events()
            return self._load_results.pop(task_id, None)

    def submit_touch(self, keys: list[ObjectKey]) -> None:
        self._engine.touch(_encode(keys))
        with self._poll_lock:
            self._drain_events()

    # ------------------------------------------------------------------
    # Delete, usage, listing, status
    # ------------------------------------------------------------------

    def delete(self, keys: list[ObjectKey]) -> None:
        """Forget ``keys`` durably; listeners hear it before this returns.

        Best effort, and it may return with keys still present (the
        controller may retry): a locked key, or a key stored again with a
        later seq, stays; if an earlier store of any key is still in flight
        past ``delete_wait_ms``, or tombstone space cannot be reserved, the
        whole call keeps its keys.
        """
        if not keys:
            return
        self._engine.delete(_encode(keys))
        with self._poll_lock:
            self._drain_events()

    def get_memory_tags(self) -> MemoryTags:
        return MemoryTags(MemorySegment.STORAGE, MemoryResidency.LOCAL)

    @property
    def supports_global_eviction(self) -> bool:
        """kvlog evicts whole segments itself, so the controller must not."""
        return False

    def get_usage(self) -> AdapterUsage:
        used, capacity, by_salt = self._engine.usage()
        return AdapterUsage(
            total_bytes_used=used,
            total_capacity_bytes=capacity,
            bytes_by_cache_salt=MappingProxyType(by_salt),
        )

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
        items = self._engine.list_keys(model_name)
        page = items[offset : offset + page_size]
        next_token = (
            str(offset + page_size) if offset + page_size < len(items) else None
        )
        return KeyListPage(
            entries=tuple(
                KeyEntry(
                    key=decode_storage_key(raw.decode()).to_encoded_object_key(),
                    size_bytes=size,
                )
                for raw, size in page
            ),
            next_page_token=next_token,
        )

    def report_status(self) -> dict:
        return self._engine.status()

    def close(self) -> None:
        """Stop the engine and close the event fds; wait until both are done.

        A close from a listener (on the event thread, or in a drain that
        holds the poll lock) only requests the close and returns before the
        engine stops. Its caller must not free in-flight buffers or reopen
        the same pool until ``wait_closed()`` returns, and must call
        ``wait_closed()`` outside the listener.
        """
        with self._close_lock:
            if not self._stopping:
                self._stopping = True
                self._event_efd.notify()
        # A listener (on the event thread, or in a drain holding the poll
        # lock) returns at once; the event thread finishes after it.
        if (
            threading.current_thread() is self._event_thread
            or self._poll_lock._is_owned()  # type: ignore[attr-defined]
        ):
            return
        self._closed.wait()

    def wait_closed(self, timeout: Optional[float] = None) -> bool:
        """Wait until a requested close is done; False if ``timeout`` ran out.

        Never call it from a listener: the close it waits for runs after
        the listener returns.
        """
        return self._closed.wait(timeout)

    def _close_efds(self) -> None:
        self._store_efd.close()
        self._lookup_efd.close()
        self._load_efd.close()
        self._event_efd.close()
