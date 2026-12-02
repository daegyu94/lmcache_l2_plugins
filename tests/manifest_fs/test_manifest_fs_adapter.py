# SPDX-License-Identifier: Apache-2.0
"""
Tests for the manifest_fs L2 adapter plugin through LMCache's plugin loader.

Every adapter is built the way ``lmcache server`` builds it: from an
``--l2-adapter`` JSON of type ``plugin``.
"""

# Standard
import argparse
import json
import mmap
import os
import re
import select
import sys
import threading
import time

# Third Party
from lmcache.v1.distributed.api import (
    MemoryLayoutDesc,
    MemoryResidency,
    MemorySegment,
    ObjectKey,
)
from lmcache.v1.distributed.internal_api import L1MemoryDesc
from lmcache.v1.distributed.key_codec import encode_storage_key
from lmcache.v1.distributed.l2_adapters import create_l2_adapter
from lmcache.v1.distributed.l2_adapters.config import (
    add_l2_adapters_args,
    parse_args_to_l2_adapters_config,
)
from lmcache.v1.memory_management import (
    MemoryFormat,
    MemoryObjMetadata,
    TensorMemoryObj,
)
from lmcache.v1.mp_observability.event_bus import get_event_bus
from lmcache.v1.platform import consume_fd
import pytest
import torch

# First Party
from lmcache_l2_plugins.manifest_fs import (
    ManifestFsL2Adapter,
    ManifestFsL2AdapterConfig,
    ManifestFsNativeL2Adapter,
)
from lmcache_l2_plugins.manifest_fs import adapter as adapter_mod
from lmcache_l2_plugins.manifest_fs import format as fmt
from lmcache_l2_plugins.manifest_fs import peers as peers_mod
from lmcache_l2_plugins.manifest_fs import pool as pool_mod
from lmcache_l2_plugins.manifest_fs.layout import fmt_fingerprint

_EMPTY_LAYOUT = MemoryLayoutDesc(shapes=[], dtypes=[])
GiB = 1 << 30


class Arena:
    """A page-aligned L1 stand-in handing out 4 KiB-aligned memory objects."""

    def __init__(self, size: int = 16 << 20) -> None:
        self._mm = mmap.mmap(-1, size)
        self.tensor = torch.frombuffer(self._mm, dtype=torch.uint8)
        self._next = 0

    def reset(self) -> None:
        """Reuse the arena from its start (earlier objects are overwritten)."""
        self._next = 0

    def desc(self, align: int = 4096) -> L1MemoryDesc:
        return L1MemoryDesc(
            ptr=self.tensor.data_ptr(), size=self.tensor.nbytes, align_bytes=align
        )

    def obj(
        self,
        shape,
        dtype=torch.float16,
        fill: float = 0.0,
        fmt=MemoryFormat.KV_2LTD,
        skew: int = 0,
    ):
        """``skew`` bytes past a page start: an object misaligned in L1."""
        nbytes = torch.Size(shape).numel() * dtype.itemsize
        start = self._next + skew
        self._next += -(-(nbytes + skew) // 4096) * 4096 + 4096  # one guard page
        raw = self.tensor[start : start + nbytes].view(dtype)
        raw.fill_(fill)
        meta = MemoryObjMetadata(
            shape=torch.Size(shape),
            dtype=dtype,
            address=start,
            phy_size=nbytes,
            fmt=fmt,
            ref_count=1,
            shapes=[torch.Size(shape)],
            dtypes=[dtype],
        )
        return TensorMemoryObj(raw, meta, parent_allocator=None)


def key(i: int, model: str = "org/model") -> ObjectKey:
    return ObjectKey(
        chunk_hash=ObjectKey.IntHash2Bytes((i * 0x9E3779B1) & 0xFFFFFFFF),
        model_name=model,
        kv_rank=0,
    )


def plugin_json(cls: str = "ManifestFsL2Adapter", **fields) -> str:
    return json.dumps(
        {
            "type": "plugin",
            "module_path": "lmcache_l2_plugins.manifest_fs",
            "class_name": cls,
            "adapter_params": fields,
        }
    )


def make_adapter(root, l1=None, **fields) -> ManifestFsL2Adapter:
    # 6 MiB over 4 streams: 1 MiB segments, objects up to 508 KiB.
    params = dict(root=root, pool_id="a", capacity_gb=6 / 1024, open_segments=4)
    params.update(fields)
    parser = add_l2_adapters_args(argparse.ArgumentParser())
    args = parser.parse_args(["--l2-adapter", plugin_json(**params)])
    (cfg,) = parse_args_to_l2_adapters_config(args).adapters
    adapter = create_l2_adapter(cfg, l1)
    assert isinstance(adapter, ManifestFsL2Adapter)
    return adapter


def make_native_adapter(root, l1=None, **fields):
    params = dict(
        root=root, pool_id="a", capacity_gb=6 / 1024, open_segments=4, io_threads=4
    )
    params.update(fields)
    parser = add_l2_adapters_args(argparse.ArgumentParser())
    args = parser.parse_args(
        ["--l2-adapter", plugin_json("ManifestFsNativeL2Adapter", **params)]
    )
    (cfg,) = parse_args_to_l2_adapters_config(args).adapters
    adapter = create_l2_adapter(cfg, l1)
    assert isinstance(adapter, ManifestFsNativeL2Adapter)
    return adapter


@pytest.fixture(params=["python", "rust"])
def adapter_factory(request):
    if request.param == "rust":
        if sys.platform != "linux":
            pytest.skip("the Rust connector requires Linux")
        return make_native_adapter
    return make_adapter


def wait_fd(fd: int) -> None:
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    assert poll.poll(10_000)
    try:
        consume_fd(fd)
    except BlockingIOError:
        pass


def store(adapter, keys, objs) -> bool:
    tid = adapter.submit_store_task(keys, objs)
    wait_fd(adapter.get_store_event_fd())
    return adapter.pop_completed_store_tasks()[tid].is_successful()


def lookup(adapter, keys) -> list[bool]:
    tid = adapter.submit_lookup_and_lock_task(keys, {0: _EMPTY_LAYOUT})
    wait_fd(adapter.get_lookup_and_lock_event_fd())
    bitmap = adapter.query_lookup_and_lock_result(tid)
    return [bitmap.test(i) for i in range(len(keys))]


def load(adapter, keys, objs) -> list[bool]:
    tid = adapter.submit_load_task(keys, objs)
    wait_fd(adapter.get_load_event_fd())
    bitmap = adapter.query_load_result(tid)
    return [bitmap.test(i) for i in range(len(keys))]


def list_all(adapter) -> list:
    page = adapter.list_l2_keys(page_size=7)
    out = list(page.entries)
    while page.next_page_token is not None:
        page = adapter.list_l2_keys(page_size=7, cursor=page.next_page_token)
        out += page.entries
    return out


class Recorder:
    def __init__(self) -> None:
        self.stored: list = []
        self.deleted: list = []

    def on_l2_keys_stored(self, keys, sizes):
        self.stored += list(zip(keys, sizes, strict=True))

    def on_l2_keys_accessed(self, keys):
        pass

    def on_l2_keys_deleted(self, keys):
        self.deleted += keys


# =============================================================================
# Config
# =============================================================================


def test_loader_builds_the_typed_config(root):
    adapter = make_adapter(root, refresh_ms=50, num_workers=2)
    try:
        status = adapter.report_status()
        assert status["type"] == "manifest_fs" and status["is_healthy"]
        assert status["log_error"] is None and status["misses"] == {}
        assert not adapter.supports_global_eviction  # the pool evicts itself
    finally:
        adapter.close()
    assert not adapter.report_status()["is_healthy"]  # closed


@pytest.mark.parametrize(
    "fields",
    [
        {"pool_id": "a", "capacity_gb": 1},
        {"root": "", "pool_id": "a", "capacity_gb": 1},
        {"root": "/x", "capacity_gb": 1},
        {"root": "/x", "pool_id": "a/b", "capacity_gb": 1},
        {"root": "/x", "pool_id": "-a", "capacity_gb": 1},
        {"root": "/x", "pool_id": "a" * 64, "capacity_gb": 1},
        {"root": "/x", "pool_id": "a"},
        {"root": "/x", "pool_id": "a", "capacity_gb": 0},
        {"root": "/x", "pool_id": "a", "capacity_gb": "1"},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "refresh_ms": 1.5},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "refresh_ms": -1},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "num_workers": 0},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "num_workers": True},
        {"root": "/x", "pool_id": "a", "capacity_gb": 1, "open_segments": 0},
    ],
)
def test_invalid_config_is_rejected(fields):
    with pytest.raises(ValueError):
        ManifestFsL2AdapterConfig.from_dict(fields)


def test_config_defaults():
    cfg = ManifestFsL2AdapterConfig.from_dict(
        {"root": "/x", "pool_id": "pool.1_a-b", "capacity_gb": 0.5}
    )
    assert (cfg.capacity_gb, cfg.refresh_ms, cfg.num_workers) == (0.5, 200, 4)


def test_help_names_every_field():
    text = ManifestFsL2AdapterConfig.help()
    for field in ("root", "pool_id", "capacity_gb", "refresh_ms", "num_workers"):
        assert field in text


def test_small_l1_alignment_is_refused_with_o_direct(root):
    arena = Arena(1 << 20)
    with pytest.raises(ValueError, match="align_bytes"):
        make_adapter(root, arena.desc(align=64))
    make_adapter(root, arena.desc(align=4096)).close()  # the pool was released


# =============================================================================
# Data path
# =============================================================================


def test_mixed_chunk_sizes_roundtrip(root, adapter_factory):
    """Two chunk sizes and an unfull tail in one batch, loaded byte-exact."""
    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    shapes = [(2, 16, 128, 8), (2, 32, 128, 8), (2, 5, 128, 8)]
    keys = [key(i) for i in range(3)]
    objs = [arena.obj(s, fill=i + 1.5) for i, s in enumerate(shapes)]
    try:
        assert store(adapter, keys, objs)
        assert store(adapter, keys, objs)  # already stored: skipped, still ok
        assert lookup(adapter, keys + [key(9)]) == [True, True, True, False]
        adapter.submit_unlock(keys)
        dst = [arena.obj(s) for s in shapes]
        assert load(adapter, keys, dst) == [True] * 3
        for a, b in zip(objs, dst, strict=True):
            assert torch.equal(a.tensor, b.tensor)
    finally:
        adapter.close()


def test_wrong_layout_or_larger_buffer_is_a_miss(root, adapter_factory):
    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    try:
        assert store(adapter, [key(1)], [arena.obj((2, 16, 64, 8), fill=3.0)])
        bigger = arena.obj((2, 17, 64, 8))
        permuted = arena.obj((2, 64, 16, 8))  # same length, other layout
        other_dtype = arena.obj((2, 16, 64, 8), dtype=torch.bfloat16)
        other_format = arena.obj((2, 16, 64, 8), fmt=MemoryFormat.KV_T2D)
        assert (
            load(adapter, [key(1)] * 4, [bigger, permuted, other_dtype, other_format])
            == [False] * 4
        )
        assert load(adapter, [key(2)], [arena.obj((2, 16, 64, 8))]) == [False]
        misses = adapter.report_status()["misses"]
        assert misses == {"length": 1, "fmt": 3, "absent": 1}
        assert load(adapter, [key(1)], [arena.obj((2, 16, 64, 8))]) == [True]
    finally:
        adapter.close()


def test_corrupt_own_object_is_a_miss_and_is_deleted(root, adapter_factory):
    """Self-heal: the load deletes the own object that failed validation and
    tells LMCache, so its usage and listeners follow."""
    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    rec = Recorder()
    adapter.set_backend_identity("plugin")
    adapter.register_listener(rec)
    try:
        assert store(adapter, [key(1)], [arena.obj((2, 16, 64, 8), fill=3.0)])
        pdir = os.path.join(root, "pools", "a")
        (seg,) = [n for n in os.listdir(pdir) if fmt.SEG_NAME.fullmatch(n)]
        with open(os.path.join(pdir, seg), "r+b") as f:
            f.seek(7)  # the only object, at offset 0
            f.write(b"\x01")
        assert load(adapter, [key(1)], [arena.obj((2, 16, 64, 8))]) == [False]
        assert adapter.report_status()["misses"] == {"crc": 1}
        assert rec.deleted == [key(1)]
        assert adapter.get_usage().total_bytes_used == 0
        assert lookup(adapter, [key(1)]) == [False]
        assert load(adapter, [key(1)], [arena.obj((2, 16, 64, 8))]) == [False]
        assert rec.deleted == [key(1)]  # reported once
    finally:
        adapter.close()


def test_oversized_object_fails_the_task(root, adapter_factory):
    arena = Arena(4 << 20)
    adapter = adapter_factory(root, arena.desc())
    try:
        assert not store(adapter, [key(1)], [arena.obj((2, 1032, 64, 2))])  # 516 KiB
        assert lookup(adapter, [key(1)]) == [False]
        assert store(
            adapter, [key(2)], [arena.obj((2, 1024, 64, 2))]
        )  # 512 KiB, the max
    finally:
        adapter.close()


def test_delete_notifies_each_deleted_key_once(root, adapter_factory):
    """Delete forgets own keys, also ones a lookup just found: lookups lock
    nothing, and the bytes stay until the segment drops, so a load already
    in flight still validates."""
    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    rec = Recorder()
    adapter.set_backend_identity("plugin")
    adapter.register_listener(rec)
    try:
        keys = [key(1), key(2)]
        assert store(adapter, keys, [arena.obj((4, 1024)), arena.obj((4, 1024))])
        assert adapter.get_usage().total_bytes_used == 2 * 2 * 4096
        assert lookup(adapter, [key(1)]) == [True]
        adapter.delete(keys + [key(3)])
        assert rec.deleted == keys
        adapter.delete(keys)
        assert rec.deleted == keys
        adapter.submit_unlock([key(1)])  # a no-op
        assert adapter.get_usage().total_bytes_used == 0
        assert lookup(adapter, keys) == [False, False]
    finally:
        adapter.close()


def test_dropped_segments_are_reported_and_usage_follows_the_pool(
    root, adapter_factory
):
    """The pool drops whole segments by itself; the adapter reports each
    dropped key, so LMCache's usage always equals the listed objects."""
    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    rec = Recorder()
    adapter.set_backend_identity("plugin")
    adapter.register_listener(rec)
    keys = [key(i) for i in range(60)]
    try:
        for k in keys:
            assert store(adapter, [k], [arena.obj((2, 32, 128, 8))])
            arena.reset()
        status = adapter.report_status()
        assert status["dropped_segments"] > 0 and rec.deleted
        assert set(rec.deleted) < set(keys)
        listed = list_all(adapter)
        assert len(listed) == status["objects"] == len(keys) - len(rec.deleted)
        assert adapter.get_usage().total_bytes_used == sum(e.size_bytes for e in listed)
        assert status["used_bytes"] <= 6 * 1024 * 1024  # never above capacity
        assert lookup(adapter, rec.deleted[:1]) == [False]
    finally:
        adapter.close()


def test_list_l2_keys_pages_in_store_order(root, adapter_factory):
    arena = Arena()
    # One open segment: segment order is store order.
    adapter = adapter_factory(root, arena.desc(), num_workers=1, open_segments=1)
    try:
        keys = [key(i) for i in range(5)] + [key(9, model="other")]
        for k in keys:
            assert store(adapter, [k], [arena.obj((4, 256))])
        page = adapter.list_l2_keys(model_name="org/model", page_size=2)
        seen = list(page.entries)
        while page.next_page_token is not None:
            assert re.fullmatch(r"\d+\.\d+\.\d+\.\d+", page.next_page_token)
            page = adapter.list_l2_keys(
                model_name="org/model", page_size=2, cursor=page.next_page_token
            )
            seen += page.entries
        assert [e.key for e in seen] == [k.to_encoded_object_key() for k in keys[:5]]
        assert {e.size_bytes for e in seen} == {4096}
        assert len(list_all(adapter)) == 6
        with pytest.raises(ValueError):
            adapter.list_l2_keys(cursor="bogus")
        with pytest.raises(ValueError):
            adapter.list_l2_keys(page_size=0)
    finally:
        adapter.close()


# =============================================================================
# Identity, tags, usage
# =============================================================================


@pytest.mark.parametrize(
    "shared, residency",
    [(True, MemoryResidency.REMOTE), (False, MemoryResidency.LOCAL)],
)
def test_memory_tags_follow_shared(root, adapter_factory, shared, residency):
    adapter = adapter_factory(root)
    try:
        adapter.set_backend_identity("plugin", shared=shared)
        tags = adapter.get_memory_tags()
        assert tags.segment == MemorySegment.STORAGE and tags.residency == residency
    finally:
        adapter.close()


def test_recovered_usage_is_counted_once_with_identity(
    root, adapter_factory, monkeypatch
):
    """Warm restart counts recovered bytes exactly once, events carry the
    backend name, and a listener registered later gets a replay."""
    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    adapter.set_backend_identity("plugin")
    keys = [key(i) for i in range(3)]
    assert store(adapter, keys, [arena.obj((2, 8, 256, 8)) for _ in keys])
    expected = adapter.get_usage().total_bytes_used
    assert expected > 0
    adapter.close()

    events = []
    adapter = adapter_factory(root, arena.desc())
    try:
        assert adapter.get_usage().total_bytes_used == 0  # nothing in __init__
        # The adapter publishes on the process-wide bus.
        monkeypatch.setattr(get_event_bus(), "publish", events.append)
        adapter.set_backend_identity("plugin", shared=True)
        adapter.set_backend_identity("plugin", shared=True)  # announced once
        assert adapter.get_usage().total_bytes_used == expected
        assert [e.metadata["backend"] for e in events] == ["plugin"]
        assert events[0].metadata["shared"] is True
        rec = Recorder()
        adapter.register_listener(rec)
        assert [k for k, _ in rec.stored] == keys
        assert sum(s for _, s in rec.stored) == expected
        assert adapter.get_usage().total_bytes_used == expected
        dst = [arena.obj((2, 8, 256, 8)) for _ in keys]
        assert load(adapter, keys, dst) == [True] * 3
    finally:
        adapter.close()


def test_changes_before_the_identity_are_counted_once(root, adapter_factory):
    """Deletes and stores that land before set_backend_identity are part of
    the one announcement: usage is what the pool holds, never less or twice."""
    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    keys = [key(i) for i in range(3)]
    assert store(adapter, keys, [arena.obj((2, 8, 256, 8)) for _ in keys])
    adapter.close()

    adapter = adapter_factory(root, arena.desc())
    try:
        adapter.delete([keys[0]])
        assert store(adapter, [keys[1], key(9)], [arena.obj((2, 8, 256, 8))] * 2)
        adapter.set_backend_identity("plugin")
        rec = Recorder()
        adapter.register_listener(rec)
        assert sorted(k.chunk_hash for k, _ in rec.stored) == sorted(
            k.chunk_hash for k in (keys[1], keys[2], key(9))
        )
        assert adapter.get_usage().total_bytes_used == sum(s for _, s in rec.stored)
    finally:
        adapter.close()


def test_log_error_reports_unhealthy_until_a_new_log_works(root, monkeypatch):
    """A pool whose manifest log cannot be written stops storing and says
    so; once a new log can be started, it stores and is healthy again."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)  # 4-block logs
    monkeypatch.setattr(pool_mod, "ROTATE_RETRY_S", 0.0)
    arena = Arena()
    adapter = make_adapter(root, arena.desc(), num_workers=1)

    real_super = fmt.write_super

    def broken(fd, sb):
        raise OSError(5, "super not writable")

    monkeypatch.setattr(fmt, "write_super", broken)
    try:
        assert adapter.report_status()["is_healthy"]
        for i in range(10):
            store(adapter, [key(i)], [arena.obj((4, 256))])
        status = adapter.report_status()
        assert not status["is_healthy"] and status["log_error"]
        assert not store(adapter, [key(99)], [arena.obj((4, 256))])
        monkeypatch.setattr(fmt, "write_super", real_super)
        assert store(adapter, [key(100)], [arena.obj((4, 256))])
        assert adapter.report_status()["is_healthy"]
    finally:
        monkeypatch.undo()
        adapter.close()


# =============================================================================
# Hung tasks and close
# =============================================================================


def _close_within(adapter, timeout_s: float) -> list:
    """Run close in a thread; return what it raised ([] if it returned)."""
    raised: list = []

    def run():
        try:
            adapter.close()
        except Exception as err:  # noqa: BLE001 - returned to the test
            raised.append(err)

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(timeout_s)
    assert not t.is_alive(), "close did not return"
    return raised


def _hang_at(monkeypatch, point):
    """Block the first store at fault ``point`` until the returned event is set."""
    entered, release = threading.Event(), threading.Event()

    def hang(p):
        if p == point:
            entered.set()
            release.wait(30)

    monkeypatch.setattr(pool_mod, "fault_hook", hang)
    return entered, release


def test_close_raises_again_until_the_stuck_store_returns(root, monkeypatch):
    """LMCache retries a close that raised: a concurrent or repeat close
    raises while the stuck store still runs and returns once it finished."""
    monkeypatch.setattr(adapter_mod, "CLOSE_WAIT_S", 0.5)
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    entered, release = _hang_at(monkeypatch, "store.after_data")
    adapter.submit_store_task([key(1)], [arena.obj((2, 8, 256, 8))])
    assert entered.wait(10)
    raised: list = []
    closers = [
        threading.Thread(target=lambda: raised.extend(_close_within(adapter, 10)))
        for _ in range(2)
    ]
    for t in closers:
        t.start()
    for t in closers:
        t.join(15)
    raised += _close_within(adapter, 10)
    assert len(raised) == 3 and all(isinstance(e, RuntimeError) for e in raised)
    with pytest.raises(RuntimeError):
        adapter.submit_store_task([key(2)], [arena.obj((2, 8, 256, 8))])
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    release.set()
    deadline = time.monotonic() + 10
    while _close_within(adapter, 10):
        assert time.monotonic() < deadline
        time.sleep(0.05)


def test_close_returns_while_a_store_hangs(root, monkeypatch):
    """A store stuck in the filesystem delays close by CLOSE_WAIT_S; close
    then raises, so the caller keeps L1, and the store publishes nothing."""
    monkeypatch.setattr(adapter_mod, "CLOSE_WAIT_S", 0.5)
    arena = Arena()
    adapter = make_adapter(root, arena.desc())
    entered, release = _hang_at(monkeypatch, "store.after_data")
    adapter.submit_store_task([key(1)], [arena.obj((2, 8, 256, 8))])
    assert entered.wait(10)
    t0 = time.monotonic()
    raised = _close_within(adapter, 10)
    assert time.monotonic() - t0 < 5.0
    assert len(raised) == 1 and isinstance(raised[0], RuntimeError)
    monkeypatch.setattr(pool_mod, "fault_hook", None)
    release.set()
    deadline = time.monotonic() + 10
    while _close_within(adapter, 10):  # until the stuck store has returned
        assert time.monotonic() < deadline
        time.sleep(0.05)
    adapter = make_adapter(root, arena.desc())
    try:
        assert lookup(adapter, [key(1)]) == [False]
    finally:
        adapter.close()


def _hang_peer_reads(monkeypatch):
    """Block every peer read until the returned event is set."""
    entered, release = threading.Semaphore(0), threading.Event()
    real = peers_mod.read_object

    def hang(*args):
        entered.release()
        release.wait(30)
        return real(*args)

    monkeypatch.setattr(peers_mod, "read_object", hang)
    return entered, release


def _wait_peer_lookup(adapter, keys):
    deadline = time.monotonic() + 10
    while lookup(adapter, keys) != [True] * len(keys):
        assert time.monotonic() < deadline
        time.sleep(0.05)


def test_hung_peer_loads_leave_own_stores_and_loads_running(root, monkeypatch):
    """Loads stuck on another pool's file take none of the threads this
    pool's stores and loads run on."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", refresh_ms=50)
    # refresh_ms far above the gap between the two loads below: neither may
    # count as stuck (and be refused as busy) before both are in the hook.
    # Three peer threads: two loads may hang on one peer (max_reads - 1).
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=1000, num_workers=3)
    release = None
    try:
        peer_keys = [key(1)]
        assert store(a, peer_keys, [arena.obj((2, 8, 256, 8), fill=1.0)])
        _wait_peer_lookup(b, peer_keys)
        entered, release = _hang_peer_reads(monkeypatch)
        for _ in range(2):  # both load threads, inside the uncapped window
            b.submit_load_task(peer_keys, [arena.obj((2, 8, 256, 8))])
        assert entered.acquire(timeout=10) and entered.acquire(timeout=10)
        own = [key(2)]
        assert store(b, own, [arena.obj((2, 8, 256, 8), fill=2.0)])
        assert load(b, own, [arena.obj((2, 8, 256, 8))]) == [True]
    finally:
        if release is not None:
            release.set()
        b.close()
        a.close()


def test_close_returns_while_a_peer_load_hangs(root, monkeypatch):
    """A load stuck on a peer's file does not block close; close raises, as
    the load may still write its L1 buffer."""
    monkeypatch.setattr(adapter_mod, "CLOSE_WAIT_S", 0.5)
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", refresh_ms=50)
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=50)
    release = None
    try:
        keys = [key(1)]
        assert store(a, keys, [arena.obj((2, 8, 256, 8), fill=1.0)])
        _wait_peer_lookup(b, keys)
        entered, release = _hang_peer_reads(monkeypatch)
        b.submit_load_task(keys, [arena.obj((2, 8, 256, 8))])
        assert entered.acquire(timeout=10)
        raised = _close_within(b, 5)
        assert len(raised) == 1 and isinstance(raised[0], RuntimeError)
    finally:
        if release is not None:
            release.set()
        a.close()


def test_own_only_load_of_a_key_deleted_before_it_runs_misses(root, monkeypatch):
    """A load submitted with every key in this pool runs on this pool's
    threads; a key deleted before it runs misses as absent and never reads
    another pool's files from those threads, even if a peer has it."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", refresh_ms=50, num_workers=1)
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=50)
    release = None
    try:
        k = [key(1)]
        assert store(b, k, [arena.obj((2, 8, 256, 8), fill=1.0)])
        assert store(a, k, [arena.obj((2, 8, 256, 8), fill=1.0)])
        peer_reads = []
        real = peers_mod.read_object

        def spy(*args):
            peer_reads.append(args)
            return real(*args)

        monkeypatch.setattr(peers_mod, "read_object", spy)
        assert store(a, [key(2)], [arena.obj((2, 8, 256, 8), fill=2.0)])
        entered, release = threading.Event(), threading.Event()
        real_read = a._pool.read

        def hang_once(*args):
            if not entered.is_set():
                entered.set()
                release.wait(10)
            return real_read(*args)

        monkeypatch.setattr(a._pool, "read", hang_once)
        # holds a's only own-load thread
        a.submit_load_task([key(2)], [arena.obj((2, 8, 256, 8))])
        assert entered.wait(10)
        tid = a.submit_load_task(k, [arena.obj((2, 8, 256, 8))])  # own: queued
        a.delete(k)
        release.set()
        deadline = time.monotonic() + 10
        while (bitmap := a.query_load_result(tid)) is None:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert not bitmap.test(0)
        assert a.report_status()["misses"] == {"absent": 1}
        assert peer_reads == []
    finally:
        if release is not None:
            release.set()
        a.close()
        b.close()


def _refresh_loops():
    return [t for t in threading.enumerate() if t.name == "manifest-fs-refresh"]


def test_a_failed_constructor_releases_what_it_opened(root, monkeypatch):
    """An error after the pool and peers were opened unwinds them: the pool
    of the same id opens again and no refresh thread is left."""
    before = len(_refresh_loops())
    real, calls = adapter_mod.create_event_notifier, []

    def second_fails():
        calls.append(1)
        if len(calls) == 2:
            raise OSError(24, "too many open files")
        return real()

    monkeypatch.setattr(adapter_mod, "create_event_notifier", second_fails)
    with pytest.raises(OSError):
        make_adapter(root)
    monkeypatch.undo()
    deadline = time.monotonic() + 10
    while len(_refresh_loops()) > before:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    make_adapter(root).close()  # the pool lock was released


def test_close_runs_every_step_even_if_one_raises(root, monkeypatch):
    old = set(_refresh_loops())
    adapter = make_adapter(root)
    (loop,) = set(_refresh_loops()) - old
    fds = [
        adapter.get_store_event_fd(),
        adapter.get_lookup_and_lock_event_fd(),
        adapter.get_load_event_fd(),
    ]
    real = pool_mod.OwnerPool.close

    def close_then_raise(self):
        real(self)
        raise OSError(5, "injected")

    monkeypatch.setattr(pool_mod.OwnerPool, "close", close_then_raise)
    with pytest.raises(OSError):
        adapter.close()
    monkeypatch.undo()
    for fd in fds:  # the event fds were closed
        with pytest.raises(OSError):
            os.fstat(fd)
    deadline = time.monotonic() + 10
    while loop.is_alive():  # the peers were closed too
        assert time.monotonic() < deadline
        time.sleep(0.01)
    make_adapter(root).close()


def test_a_key_stored_again_after_a_delete_is_listed_once(root, adapter_factory):
    arena = Arena()
    adapter = adapter_factory(root, arena.desc(), num_workers=1)
    try:
        for _ in range(2):
            assert store(adapter, [key(1)], [arena.obj((4, 256))])
            adapter.delete([key(1)])
        assert store(adapter, [key(1)], [arena.obj((4, 256))])
        assert [e.key for e in list_all(adapter)] == [key(1).to_encoded_object_key()]
    finally:
        adapter.close()


def test_a_raising_access_listener_does_not_lose_the_load_result(root, adapter_factory):
    class Raising(Recorder):
        def on_l2_keys_accessed(self, keys):
            raise RuntimeError("listener bug")

    arena = Arena()
    adapter = adapter_factory(root, arena.desc())
    adapter.register_listener(Raising())
    try:
        assert store(adapter, [key(1)], [arena.obj((2, 8, 256, 8), fill=2.0)])
        dst = arena.obj((2, 8, 256, 8))
        assert load(adapter, [key(1)], [dst]) == [True]
        assert torch.all(dst.tensor == 2.0)
        assert load(adapter, [key(1)], [arena.obj((2, 8, 256, 8))]) == [True]
    finally:
        adapter.close()


def test_an_own_load_does_not_wait_for_a_store_task(root, monkeypatch):
    """Own loads run on their own task threads: a store task stuck between
    its writes and its publish leaves them running."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", num_workers=1)
    release = None
    try:
        assert store(a, [key(1)], [arena.obj((2, 8, 256, 8), fill=1.0)])
        entered, release = _hang_at(monkeypatch, "store.after_data")
        a.submit_store_task([key(2)], [arena.obj((2, 8, 256, 8))])  # holds a's thread
        assert entered.wait(10)
        tid = a.submit_load_task([key(1)], [arena.obj((2, 8, 256, 8))])
        deadline = time.monotonic() + 10
        while (bitmap := a.query_load_result(tid)) is None:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert bitmap.test(0)
    finally:
        if release is not None:
            release.set()
        a.close()


def test_open_segments_defaults_to_16(root):
    cfg = ManifestFsL2AdapterConfig.from_dict(
        {"root": root, "pool_id": "a", "capacity_gb": 1}
    )
    assert cfg.open_segments == 16


def test_open_segments_sets_the_pool_streams_apart_from_the_workers(root):
    arena = Arena()
    a = make_adapter(root, arena.desc(), pool_id="a", num_workers=2, open_segments=8)
    try:
        assert len(a._pool._open) == 8
        assert a._workers._max_workers == 2
    finally:
        a.close()
    b = make_adapter(root, arena.desc(), pool_id="b", num_workers=3, open_segments=5)
    try:
        assert len(b._pool._open) == 5
    finally:
        b.close()


@pytest.mark.parametrize(
    "writer,reader",
    [(make_adapter, make_native_adapter), (make_native_adapter, make_adapter)],
    ids=["python-to-rust", "rust-to-python"],
)
def test_pool_format_interoperates(root, writer, reader):
    """Both implementations replay the other's log and validate padded bytes."""
    arena = Arena()
    keys = [key(1), key(2), key(3)]
    shapes = [(2, 32, 8), (2, 33, 8), (2, 137, 8)]
    objs = [arena.obj(shape, fill=i + 1) for i, shape in enumerate(shapes)]
    adapter = writer(root, arena.desc())
    try:
        assert store(adapter, keys, objs)
        adapter.delete([keys[1]])
    finally:
        adapter.close()

    adapter = reader(root, arena.desc())
    try:
        assert lookup(adapter, keys) == [True, False, True]
        destinations = [arena.obj(shape) for shape in shapes]
        assert load(adapter, keys, destinations) == [True, False, True]
        for i in (0, 2):
            assert torch.equal(objs[i].tensor, destinations[i].tensor)
    finally:
        adapter.close()


# =============================================================================
# Rust connector: in-place L1 I/O
# =============================================================================


def _outside(arena, objs) -> torch.Tensor:
    """The arena bytes outside every object's range."""
    mask = torch.ones(arena.tensor.numel(), dtype=torch.bool)
    for o in objs:
        mask[o.metadata.address : o.metadata.address + o.metadata.phy_size] = False
    return arena.tensor[mask].clone()


@pytest.mark.parametrize("skew", [0, 8, 512])
def test_native_objects_round_trip_in_place(root, skew):
    """Lengths < 4 KiB, k * 4 KiB and k * 4 KiB + r, at aligned and misaligned
    L1 addresses, load byte-exact and write no L1 byte outside the object;
    only misaligned objects go through the scratch path."""
    arena = Arena()
    adapter = make_native_adapter(root, arena.desc())
    shapes = [(2, 100), (2, 2048), (2, 1030), (2, 16, 128, 8)]
    keys = [key(i) for i in range(len(shapes))]
    objs = [arena.obj(s, fill=i + 1.5, skew=skew) for i, s in enumerate(shapes)]
    try:
        assert store(adapter, keys, objs)
        dst = [arena.obj(s, skew=skew) for s in shapes]
        arena.tensor[dst[0].metadata.address - 64 :].fill_(0xEE)
        before = _outside(arena, dst)
        assert load(adapter, keys, dst) == [True] * len(shapes)
        for a, b in zip(objs, dst, strict=True):
            assert torch.equal(a.tensor, b.tensor)
        assert torch.equal(_outside(arena, dst), before)
        status = adapter.report_status()
        sizes = [o.metadata.phy_size for o in objs]
        if skew:
            assert status["unaligned_objects"] == 2 * len(shapes)
            assert status["bounce_bytes"] == 2 * sum(sizes)
        else:
            assert status["unaligned_objects"] == 0
            assert status["bounce_bytes"] == 2 * sum(n % 4096 for n in sizes)
    finally:
        adapter.close()


def test_native_corrupt_tail_is_a_miss(root):
    """A flipped byte in the bounced tail fails the check: a miss, deleted."""
    arena = Arena()
    adapter = make_native_adapter(root, arena.desc())
    try:
        assert store(adapter, [key(1)], [arena.obj((2, 1030), fill=3.0)])
        pdir = os.path.join(root, "pools", "a")
        (seg,) = [n for n in os.listdir(pdir) if fmt.SEG_NAME.fullmatch(n)]
        with open(os.path.join(pdir, seg), "r+b") as f:
            f.seek(4100)  # in the last, partial block
            f.write(b"\x01")
        assert load(adapter, [key(1)], [arena.obj((2, 1030))]) == [False]
        assert adapter.report_status()["misses"] == {"crc": 1}
        assert lookup(adapter, [key(1)]) == [False]
    finally:
        adapter.close()


def test_native_many_tasks_in_flight_round_trip(root):
    """Rounds of overlapping store and load tasks, each object distinct."""
    arena = Arena(48 << 20)
    adapter = make_native_adapter(root, arena.desc(), capacity_gb=64 / 1024)
    shape = (2, 16, 128, 8)  # 64 KiB
    try:
        for r in range(4):
            arena.reset()
            tasks = [[key(r * 1000 + t * 10 + i) for i in range(8)] for t in range(8)]
            src = [
                [arena.obj(shape, fill=float(r * 64 + t * 8 + i)) for i in range(8)]
                for t in range(8)
            ]
            tids = [
                adapter.submit_store_task(k, o) for k, o in zip(tasks, src, strict=True)
            ]
            done: dict = {}
            deadline = time.monotonic() + 30
            while len(done) < len(tids):
                assert time.monotonic() < deadline
                done.update(adapter.pop_completed_store_tasks())
                time.sleep(0.005)
            assert all(done[t].is_successful() for t in tids)
            dst = [[arena.obj(shape) for _ in range(8)] for _ in range(8)]
            tids = [
                adapter.submit_load_task(k, o) for k, o in zip(tasks, dst, strict=True)
            ]
            for tid in tids:
                while (bitmap := adapter.query_load_result(tid)) is None:
                    assert time.monotonic() < deadline
                    time.sleep(0.005)
                assert all(bitmap.test(i) for i in range(8))
            for a, b in zip(sum(src, []), sum(dst, []), strict=True):
                assert torch.equal(a.tensor, b.tensor)
    finally:
        adapter.close()


@pytest.mark.parametrize("how", ["close", "drop"])
def test_native_close_waits_for_in_flight_loads(root, how):
    """close (or dropping the connector unclosed) returns only after every
    in-place load ended: no L1 byte changes afterwards."""
    # First Party
    from lmcache_l2_plugins.manifest_fs._native import Connector

    arena = Arena(48 << 20)
    shape = (2, 16, 128, 8)
    adapter = make_native_adapter(root, arena.desc(), capacity_gb=64 / 1024)
    keys = [key(i) for i in range(64)]
    try:
        assert store(adapter, keys, [arena.obj(shape, fill=7.0) for _ in keys])
    finally:
        adapter.close()
    client = Connector(root, "a", 64 << 20, 200, 4, 4, 4, 20, True, True)
    names = [encode_storage_key(k) for k in keys]
    fp = fmt_fingerprint(arena.obj(shape).metadata)
    for _ in range(4):
        dst = [arena.obj(shape) for _ in keys]
        views = [memoryview(o.byte_array) for o in dst]
        client.submit_batch_get_with_fingerprints(names, views, [fp] * len(keys))
    del views, dst
    if how == "close":
        client.close()
    else:
        del client
    after = arena.tensor.clone()
    time.sleep(0.2)
    assert torch.equal(arena.tensor, after)


def test_native_loads_into_uninitialized_targets(root):
    """The native API loads into buffers never written before (numpy.empty,
    a fresh mmap), aligned or not, byte-exact."""
    # Third Party
    import numpy as np

    # First Party
    from lmcache_l2_plugins.manifest_fs._native import Connector

    arena = Arena()
    shapes = [(2, 100), (2, 2048), (2, 1030), (2, 16, 128, 8)]
    keys = [key(i) for i in range(len(shapes))]
    objs = [arena.obj(s, fill=i + 2.5) for i, s in enumerate(shapes)]
    adapter = make_native_adapter(root, arena.desc())
    try:
        assert store(adapter, keys, objs)
    finally:
        adapter.close()
    client = Connector(root, "a", 6 << 20, 200, 4, 4, 4, 20, True, True)
    try:
        sizes = [o.metadata.phy_size for o in objs]
        fresh = mmap.mmap(-1, sum(-(-n // 4096) * 4096 for n in sizes))
        targets, at = [], 0
        for n in sizes:
            targets.append(memoryview(fresh)[at : at + n])
            at += -(-n // 4096) * 4096
        targets += [memoryview(np.empty(n, dtype=np.uint8)) for n in sizes]
        names = [encode_storage_key(k) for k in keys] * 2
        prints = [fmt_fingerprint(o.metadata) for o in objs] * 2
        fid = client.submit_batch_get_with_fingerprints(names, targets, prints)
        wait_fd(client.event_fd())
        ((got, ok, _, hits),) = client.drain_completions()
        assert got == fid and ok and hits == [True] * len(targets)
        for i, t in enumerate(targets):
            src = objs[i % len(objs)].byte_array
            assert bytes(t) == bytes(src)
    finally:
        client.close()


def test_native_lookups_concurrent_with_submits_and_close(root):
    """Lookups release the GIL inside the connector while other threads
    store, delete and finally close: none sees "Already borrowed" (or a
    closed fd); after close, calls fail only as closed."""
    arena = Arena(32 << 20)
    adapter = make_native_adapter(root, arena.desc(), capacity_gb=64 / 1024)
    shape = (2, 16, 64, 8)  # 32 KiB
    keys = [key(i) for i in range(64)]
    assert store(adapter, keys[:8], [arena.obj(shape, fill=1.0) for _ in range(8)])
    srcs = [arena.obj(shape, fill=2.0) for _ in range(8)]
    stop = threading.Event()
    errors: list = []

    def guarded(fn):
        def run():
            while not stop.is_set():
                try:
                    fn()
                except RuntimeError as err:
                    if "closed" not in str(err):
                        errors.append(err)
                    return
                except Exception as err:  # noqa: BLE001 - reported below
                    errors.append(err)
                    return

        return threading.Thread(target=run, daemon=True)

    def looks():
        tid = adapter.submit_lookup_and_lock_task(keys, {0: _EMPTY_LAYOUT})
        adapter.query_lookup_and_lock_result(tid)

    turn = iter(range(1 << 30))

    def writes():
        i = next(turn) % 7 + 1
        adapter.submit_store_task(keys[8 * i : 8 * i + 8], srcs)
        adapter.delete(keys[8 * i : 8 * i + 4])

    threads = [guarded(looks) for _ in range(4)] + [guarded(writes) for _ in range(2)]
    for t in threads:
        t.start()
    time.sleep(1.0)
    adapter.close()
    time.sleep(0.2)
    stop.set()
    for t in threads:
        t.join(10)
        assert not t.is_alive()
    assert errors == []
