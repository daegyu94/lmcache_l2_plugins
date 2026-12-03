# SPDX-License-Identifier: Apache-2.0
"""CPU tests for the kvlog adapter on file-backed devices."""

# Standard
from collections import Counter
import hashlib
import os
import select
import threading
import time

# Third Party
from lmcache.v1.distributed.api import ObjectKey
from lmcache.v1.distributed.internal_api import L2AdapterListener
from lmcache.v1.distributed.l2_adapters import create_l2_adapter
from lmcache.v1.distributed.l2_adapters.plugin_l2_adapter import PluginL2AdapterConfig
from lmcache.v1.memory_management import (
    MemoryFormat,
    MemoryObjMetadata,
    TensorMemoryObj,
)
from lmcache.v1.platform import consume_fd
import pytest
import torch

# First Party
from lmcache_l2_plugins.kvlog import KvlogL2Adapter, KvlogL2AdapterConfig
from lmcache_l2_plugins.kvlog.device import MAX_RUN_OBJECTS, DeviceLog, IoOp
from lmcache_l2_plugins.kvlog.format import DATA_START, object_span

SEG = 32 << 20


def _devices(tmp_path, n: int, segments: int) -> list[str]:
    paths = []
    for i in range(n):
        p = tmp_path / f"dev{i}"
        with open(p, "wb") as f:
            f.truncate(DATA_START + segments * SEG)
        paths.append(str(p))
    return paths


def _config(paths, **overrides) -> KvlogL2AdapterConfig:
    d = {
        "pool_name": "test",
        "devices": paths,
        "format_if_empty": True,
        "segment_bytes": SEG,
        "use_odirect": False,
        "io_threads_per_device": 2,
    }
    d.update(overrides)
    return KvlogL2AdapterConfig.from_dict(d)


def _key(chunk: int, rank: int = 0, world: int = 1, group: int = 0) -> ObjectKey:
    return ObjectKey(
        chunk_hash=hashlib.blake2b(chunk.to_bytes(8, "big"), digest_size=32).digest(),
        model_name="m",
        kv_rank=ObjectKey.ComputeKVRank(world, rank, world, rank),
        object_group_id=group,
    )


def _obj(size: int, fill: int) -> TensorMemoryObj:
    backing = torch.empty(size + 4096, dtype=torch.uint8)
    off = (-backing.data_ptr()) % 4096
    raw = backing[off : off + size]
    raw.copy_(
        torch.arange(size, dtype=torch.int64).add_(fill).remainder_(251).to(torch.uint8)
    )
    meta = MemoryObjMetadata(
        shape=torch.Size([size]),
        dtype=torch.uint8,
        address=0,
        phy_size=size,
        fmt=MemoryFormat.KV_2LTD,
        ref_count=1,
    )
    return TensorMemoryObj(raw_data=raw, metadata=meta, parent_allocator=None)


def _wait(efd: int, timeout: float = 30.0) -> None:
    poller = select.poll()
    poller.register(efd, select.POLLIN)
    assert poller.poll(timeout * 1000), "timed out waiting for the adapter"
    consume_fd(efd)


def _store(adapter, keys, objs) -> None:
    tid = adapter.submit_store_task(keys, objs)
    while True:
        done = adapter.pop_completed_store_tasks()
        if tid in done:
            assert done[tid].is_successful()
            return
        _wait(adapter.get_store_event_fd())


def _lookup(adapter, keys) -> list[bool]:
    tid = adapter.submit_lookup_and_lock_task(keys, {})
    while (bitmap := adapter.query_lookup_and_lock_result(tid)) is None:
        _wait(adapter.get_lookup_and_lock_event_fd())
    return [bitmap.test(i) for i in range(len(keys))]


def _load(adapter, keys, objs) -> list[bool]:
    tid = adapter.submit_load_task(keys, objs)
    while (bitmap := adapter.query_load_result(tid)) is None:
        _wait(adapter.get_load_event_fd())
    return [bitmap.test(i) for i in range(len(keys))]


class _Recorder(L2AdapterListener):
    def __init__(self) -> None:
        self.stored: list[ObjectKey] = []
        self.deleted: list[ObjectKey] = []

    def on_l2_keys_stored(self, keys, sizes):
        self.stored.extend(keys)

    def on_l2_keys_accessed(self, keys):
        pass

    def on_l2_keys_deleted(self, keys):
        self.deleted.extend(keys)


def test_config_rejects_bad_values(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    with pytest.raises(ValueError):
        _config([])
    with pytest.raises(ValueError):
        _config(paths + paths)
    with pytest.raises(ValueError):
        _config(paths, segment_bytes=SEG + 4096)
    with pytest.raises(ValueError):
        _config(paths, placement="random")
    with pytest.raises(ValueError):
        _config(paths, reclaim_low_watermark=0.5, reclaim_high_watermark=0.1)


def test_round_trip_with_unaligned_sizes(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 4, 4)))
    try:
        keys = [_key(c) for c in range(10)]
        sizes = [(1 << 20) + 123 * c for c in range(10)]
        _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
        assert _lookup(adapter, keys + [_key(99)]) == [True] * 10 + [False]
        out = [_obj(s, 0) for s in sizes]
        assert _load(adapter, keys, out) == [True] * 10
        for c, (s, o) in enumerate(zip(sizes, out, strict=True)):
            assert torch.equal(o.raw_data, _obj(s, c).raw_data)
        adapter.submit_unlock(keys)
    finally:
        adapter.close()


def test_prefix_striped_placement_balances_any_prefix(tmp_path):
    n, chunks, world = 4, 8, 2
    cfg = _config(_devices(tmp_path, n, 4), stripe_unit_target_bytes=1)
    adapter = KvlogL2Adapter(cfg)
    try:
        # The controller looks up one row per kv rank, each in chunk order.
        rows = [[_key(c, r, world) for c in range(chunks)] for r in range(world)]
        assert not any(_lookup(adapter, rows[0] + rows[1]))
        # The store controller then sends one batch per kv rank.
        for r in range(world):
            _store(adapter, rows[r], [_obj(4096, c) for c in range(chunks)])
        placed = {}
        for r in range(world):
            for c, k in enumerate(rows[r]):
                placed[(c, r)] = adapter._index[_ident(k)].dev
        for depth in range(1, chunks + 1):
            load = Counter(placed[(c, r)] for c in range(depth) for r in range(world))
            assert max(load.values()) - min(load.get(d, 0) for d in range(n)) <= 1
        assert adapter.report_status()["stats"]["hint_hits"] == chunks * world
    finally:
        adapter.close()


def test_hash_placement_is_available_for_comparison(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 3, 4), placement="hash"))
    try:
        keys = [_key(c) for c in range(6)]
        _store(adapter, keys, [_obj(8192, c) for c in range(6)])
        assert _lookup(adapter, keys) == [True] * 6
    finally:
        adapter.close()


def test_recovery_restores_index_and_data(tmp_path):
    paths = _devices(tmp_path, 2, 4)
    keys = [_key(c) for c in range(6)]
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(70000, c) for c in range(6)])
    adapter.close()

    rec = _Recorder()
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [True] * 6
        out = [_obj(70000, 0) for _ in keys]
        assert _load(adapter, keys, out) == [True] * 6
        assert torch.equal(out[5].raw_data, _obj(70000, 5).raw_data)
        adapter.register_listener(rec)
    finally:
        adapter.close()


def test_refuses_unformatted_or_foreign_devices(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    with pytest.raises(ValueError, match="format_if_empty"):
        KvlogL2Adapter(_config(paths, format_if_empty=False))
    KvlogL2Adapter(_config(paths)).close()
    with pytest.raises(ValueError, match="pool"):
        KvlogL2Adapter(_config(paths, pool_name="other"))


def test_reclaim_drops_oldest_segments_with_whole_gangs(tmp_path):
    cfg = _config(
        _devices(tmp_path, 2, 4),
        reclaim_low_watermark=0.3,
        reclaim_high_watermark=0.6,
        placement="hash",
    )
    adapter = KvlogL2Adapter(cfg)
    rec = _Recorder()
    adapter.register_listener(rec)
    try:
        size = 7 << 20  # four objects fill a 32 MiB segment
        first = [_key(c, r, 2) for c in range(4) for r in range(2)]
        _store(adapter, first, [_obj(size, i) for i in range(len(first))])
        later = [_key(c, r, 2) for c in range(100, 112) for r in range(2)]
        for i in range(0, len(later), 2):
            _store(adapter, later[i : i + 2], [_obj(size, 0), _obj(size, 1)])
        status = adapter.report_status()
        assert status["stats"]["reclaimed_segments"] > 0
        hits = _lookup(adapter, first)
        adapter.submit_unlock(first)
        # A chunk is either fully present or fully gone: no partial gangs.
        for c in range(4):
            assert hits[2 * c] == hits[2 * c + 1]
        assert not all(hits)
        assert rec.deleted
    finally:
        adapter.close()


def test_loads_through_lmcache_plugin_loader(tmp_path):
    paths = _devices(tmp_path, 2, 2)
    config = PluginL2AdapterConfig.from_dict(
        {
            "module_path": "lmcache_l2_plugins.kvlog.adapter",
            "class_name": "KvlogL2Adapter",
            "adapter_params": {
                "pool_name": "test",
                "devices": paths,
                "format_if_empty": True,
                "segment_bytes": SEG,
                "use_odirect": False,
            },
        }
    )
    adapter = create_l2_adapter(config)
    try:
        assert isinstance(adapter, KvlogL2Adapter)
        fds = {
            adapter.get_store_event_fd(),
            adapter.get_lookup_and_lock_event_fd(),
            adapter.get_load_event_fd(),
        }
        assert len(fds) == 3
    finally:
        adapter.close()


@pytest.mark.skipif(not hasattr(os, "O_DIRECT"), reason="needs O_DIRECT")
def test_odirect_round_trip_when_supported(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    try:
        adapter = KvlogL2Adapter(_config(paths, use_odirect=True))
    except OSError:
        pytest.skip("filesystem rejects O_DIRECT")
    try:
        keys = [_key(c) for c in range(3)]
        sizes = [4096 * 7, (1 << 20) + 1, 5000]
        _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
        assert _lookup(adapter, keys) == [True] * 3
        out = [_obj(s, 0) for s in sizes]
        assert _load(adapter, keys, out) == [True] * 3
        assert torch.equal(out[1].raw_data, _obj(sizes[1], 1).raw_data)
    finally:
        adapter.close()


def _ident(key: ObjectKey) -> bytes:
    # Third Party
    from lmcache.v1.distributed.key_codec import encode_storage_key

    # First Party
    from lmcache_l2_plugins.kvlog.format import identity_hash

    return identity_hash(encode_storage_key(key).encode())


@pytest.mark.parametrize("ranks", [1, 2, 4, 8])
@pytest.mark.parametrize("u_max", [1, 2, 8])
@pytest.mark.parametrize("width", [15, 4, 7])
def test_stripe_slot_balances_every_prefix(ranks, u_max, width):
    # First Party
    from lmcache_l2_plugins.kvlog.adapter import stripe_slot

    load = [0] * width
    for depth in range(64):
        for r in range(ranks):
            load[stripe_slot(r, ranks, depth, u_max, width)] += 1
        # Every prefix is within one extent of perfectly even.
        assert max(load) - min(load) <= max(u_max, 1) + (ranks > width)
    # Short prefixes fan out: the first chunks of each rank use distinct slots.
    first = {
        stripe_slot(r, ranks, j, u_max, width)
        for r in range(ranks)
        for j in range(max(1, width // ranks))
    }
    assert len(first) == min(width, ranks * max(1, width // ranks))


def test_stripe_width_limits_devices_per_chain(tmp_path):
    cfg = _config(_devices(tmp_path, 6, 4), stripe_width=3, stripe_unit_target_bytes=1)
    adapter = KvlogL2Adapter(cfg)
    try:
        keys = [_key(c) for c in range(12)]
        assert not any(_lookup(adapter, keys))
        _store(adapter, keys, [_obj(4096, c) for c in range(12)])
        devs = {adapter._index[_ident(k)].dev for k in keys}
        assert len(devs) == 3
        assert adapter.report_status()["stripe_width"] == 3
    finally:
        adapter.close()


def test_shed_store_reports_failure(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 2)))
    dev = adapter._devices[0]
    try:
        # A 40 MiB object never fits a 32 MiB segment. It is rejected at
        # submit: not an I/O error, so it cannot fail the device.
        tid = adapter.submit_store_task([_key(1)], [_obj(40 << 20, 1)])
        while (done := adapter.pop_completed_store_tasks()).get(tid) is None:
            _wait(adapter.get_store_event_fd())
        assert not done[tid].is_successful()
        stats = adapter.report_status()["stats"]
        assert stats["store_failures"] == 1
        assert stats["shed"] == 0
        assert dev.consecutive_errors == 0 and not dev.failed
        assert dev.bytes_written == 0 and dev.queued() == (0, 0)
        assert _lookup(adapter, [_key(1)]) == [False]
    finally:
        adapter.close()


def test_listener_registered_after_recovery_sees_keys(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, [_key(c) for c in range(3)], [_obj(8192, c) for c in range(3)])
    adapter.close()
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        rec = _Recorder()
        adapter.register_listener(rec)
        assert {k.chunk_hash for k in rec.stored} == {
            _key(c).chunk_hash for c in range(3)
        }
    finally:
        adapter.close()


def test_first_load_after_recovery_drops_torn_object(tmp_path):
    # A write torn by a crash leaves a valid header over a bad payload. The
    # first load of a recovered object checks its hash.
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogL2Adapter(_config(paths))
    keys = [_key(1), _key(2)]
    _store(adapter, keys, [_obj(1 << 20, 1), _obj(1 << 20, 2)])
    entry = adapter._index[_ident(_key(1))]
    off = adapter._devices[0].segment_offset(entry.seg) + entry.off + 4096 + 100
    adapter.close()
    with open(paths[0], "r+b") as f:
        f.seek(off)
        f.write(b"\xff" * 16)
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [True, True]
        out = [_obj(1 << 20, 0), _obj(1 << 20, 0)]
        assert _load(adapter, keys, out) == [False, True]
        adapter.submit_unlock(keys)
        assert torch.equal(out[1].raw_data, _obj(1 << 20, 2).raw_data)
        assert _lookup(adapter, keys) == [False, True]
        assert adapter.report_status()["stats"]["torn_dropped"] == 1
        # Verified once, the good object is not checked again.
        assert adapter._index[_ident(_key(2))].verified
    finally:
        adapter.close()


def test_verify_payload_on_read_catches_corruption(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogL2Adapter(
        _config(paths, verify_payload_on_read=True, fail_threshold=1)
    )
    try:
        _store(adapter, [_key(1)], [_obj(1 << 20, 1)])
        entry = adapter._index[_ident(_key(1))]
        off = adapter._devices[0].segment_offset(entry.seg) + entry.off + 4096 + 100
        with open(paths[0], "r+b") as f:
            f.seek(off)
            f.write(b"\xff" * 16)
        assert _lookup(adapter, [_key(1)]) == [True]
        assert _load(adapter, [_key(1)], [_obj(1 << 20, 0)]) == [False]
        # A payload that fails its check is not an I/O error: the device
        # must stay healthy even at fail_threshold=1.
        dev = adapter._devices[0]
        assert dev.consecutive_errors == 0 and not dev.failed
    finally:
        adapter.close()


def test_runs_coalesce_small_objects(tmp_path):
    # 1 MiB objects with an 8 MiB stripe unit: each device gets runs of up
    # to 8 contiguous objects, written and read in one request each.
    cfg = _config(_devices(tmp_path, 2, 4))
    adapter = KvlogL2Adapter(cfg)
    try:
        keys = [_key(c) for c in range(24)]
        assert not any(_lookup(adapter, keys))
        _store(adapter, keys, [_obj(1 << 20, c) for c in range(24)])
        out = [_obj(1 << 20, 0) for _ in keys]
        assert _load(adapter, keys, out) == [True] * 24
        for c in (0, 7, 8, 23):
            assert torch.equal(out[c].raw_data, _obj(1 << 20, c).raw_data)
    finally:
        adapter.close()


def test_geometry_larger_than_capacity_is_refused(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    KvlogL2Adapter(_config(paths)).close()
    with pytest.raises(ValueError, match="formatted for"):
        KvlogL2Adapter(_config(paths, capacity_bytes=DATA_START + 2 * SEG))


def test_lost_header_after_crash_is_a_miss(tmp_path):
    # Header written but payload lost: recovery must not serve it.
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogL2Adapter(_config(paths))
    adapter._devices[0].ordered_header = True
    keys = [_key(c) for c in range(3)]
    sizes = [(1 << 20) + 7, 4096 * 5, 70000]
    _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
    out = [_obj(s, 0) for s in sizes]
    assert _load(adapter, keys, out) == [True] * 3
    assert torch.equal(out[0].raw_data, _obj(sizes[0], 0).raw_data)
    lost = adapter._index[_ident(keys[2])]
    hdr_off = adapter._devices[0].segment_offset(lost.seg) + lost.off
    adapter.close()
    # A crash between payload and header leaves no header: the object and
    # everything after it in the open segment become misses.
    with open(paths[0], "r+b") as f:
        f.seek(hdr_off)
        f.write(b"\0" * 4096)
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [True, True, False]
        out = [_obj(s, 0) for s in sizes[:2]]
        assert _load(adapter, keys[:2], out) == [True, True]
        assert torch.equal(out[1].raw_data, _obj(sizes[1], 1).raw_data)
    finally:
        adapter.close()


def test_objects_larger_than_inflight_cap_complete(tmp_path):
    cfg = _config(_devices(tmp_path, 1, 2), max_inflight_bytes_per_device=1 << 20)
    adapter = KvlogL2Adapter(cfg)
    try:
        keys = [_key(c) for c in range(4)]
        _store(adapter, keys, [_obj(3 << 20, c) for c in range(4)])
        assert _load(adapter, keys, [_obj(3 << 20, 0) for _ in keys]) == [True] * 4
    finally:
        adapter.close()


def test_store_falls_back_when_target_device_cannot_take_it(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 2, 4)))
    try:
        adapter._devices[0].failed = True
        keys = [_key(c) for c in range(8)]
        assert not any(_lookup(adapter, keys))
        _store(adapter, keys, [_obj(1 << 20, c) for c in range(8)])
        assert {adapter._index[_ident(k)].dev for k in keys} == {1}
        out = [_obj(1 << 20, 0) for _ in keys]
        assert _load(adapter, keys, out) == [True] * 8
        assert torch.equal(out[5].raw_data, _obj(1 << 20, 5).raw_data)
    finally:
        adapter.close()


def test_store_sheds_and_fails_when_no_device_can_take_it(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 2, 4)))
    try:
        for dev in adapter._devices:
            dev.failed = True
        tid = adapter.submit_store_task([_key(1)], [_obj(4096, 1)])
        while (done := adapter.pop_completed_store_tasks()).get(tid) is None:
            _wait(adapter.get_store_event_fd())
        assert not done[tid].is_successful()
        assert adapter.report_status()["stats"]["shed"] == 1
    finally:
        adapter.close()


def test_object_larger_than_a_run_but_within_a_segment_is_stored(tmp_path):
    # Runs group objects up to MAX_RUN_BYTES, but a single object may be as
    # large as a segment (70B models at TP1 have 80 MiB chunks).
    seg = 128 << 20
    paths = []
    for i in range(1):
        p = tmp_path / f"big{i}"
        with open(p, "wb") as f:
            f.truncate(DATA_START + 3 * seg)
        paths.append(str(p))
    adapter = KvlogL2Adapter(_config(paths, segment_bytes=seg))
    try:
        keys = [_key(1), _key(2)]
        _store(adapter, keys, [_obj(80 << 20, 1), _obj(80 << 20, 2)])
        out = [_obj(80 << 20, 0), _obj(80 << 20, 0)]
        assert _load(adapter, keys, out) == [True, True]
        assert torch.equal(out[1].raw_data, _obj(80 << 20, 2).raw_data)
    finally:
        adapter.close()


def test_full_device_is_not_failed(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 2, 4), fail_threshold=2))
    try:
        # Device 0 always reports no space; that is not an I/O error.
        adapter._devices[0].allocate = lambda span, next_epoch: None
        for c in range(12):
            _store(adapter, [_key(c)], [_obj(4096, c)])
        assert not adapter._devices[0].failed
        assert adapter._devices[0].consecutive_errors == 0
        assert {adapter._index[_ident(_key(c))].dev for c in range(12)} == {1}
    finally:
        adapter.close()


def test_failing_listener_does_not_lose_results(tmp_path):
    class Boom(_Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            raise RuntimeError("listener failure")

        def on_l2_keys_accessed(self, keys):
            raise RuntimeError("listener failure")

    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 2)))
    adapter.register_listener(Boom())
    try:
        _store(adapter, [_key(1)], [_obj(8192, 1)])
        assert _lookup(adapter, [_key(1)]) == [True]
        assert _load(adapter, [_key(1)], [_obj(8192, 0)]) == [True]
    finally:
        adapter.close()


def test_io_error_on_first_load_keeps_the_object(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, [_key(1)], [_obj(1 << 20, 1)])
    adapter.close()
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        dev = adapter._devices[0]
        real = dev.read_run
        dev.read_run = lambda off, items: ([False] * len(items), True)
        assert _lookup(adapter, [_key(1)]) == [True]
        assert _load(adapter, [_key(1)], [_obj(1 << 20, 0)]) == [False]
        adapter.submit_unlock([_key(1)])
        dev.read_run = real
        assert _lookup(adapter, [_key(1)]) == [True]
        out = _obj(1 << 20, 0)
        assert _load(adapter, [_key(1)], [out]) == [True]
        assert torch.equal(out.raw_data, _obj(1 << 20, 1).raw_data)
    finally:
        adapter.close()


def test_segment_header_io_error_fails_device_and_sheds(tmp_path, monkeypatch):
    # A drive whose segment-header writes fail must accumulate errors and be
    # failed, not look like a full device (M1 on the allocate path).
    adapter = KvlogL2Adapter(
        _config(_devices(tmp_path, 1, 4), fail_threshold=2, io_threads_per_device=1)
    )
    dev = adapter._devices[0]
    real = os.pwritev

    def boom(fd, *args, **kwargs):
        if fd == dev.fd:
            raise OSError(5, "EIO")
        return real(fd, *args, **kwargs)

    monkeypatch.setattr(os, "pwritev", boom)
    try:
        for c in range(2):
            tid = adapter.submit_store_task([_key(c)], [_obj(1 << 20, c)])
            while (done := adapter.pop_completed_store_tasks()).get(tid) is None:
                _wait(adapter.get_store_event_fd())
            assert not done[tid].is_successful()
        status = adapter.report_status()
        assert dev.failed
        assert dev.consecutive_errors >= 2
        assert status["stats"]["shed"] >= 2
        assert status["is_healthy"] is False
    finally:
        adapter.close()


def test_io_error_fails_device_and_drops_entries(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogL2Adapter(_config(paths, fail_threshold=1))
    try:
        _store(adapter, [_key(1)], [_obj(1 << 20, 1)])
        dev = adapter._devices[0]
        dev.read_run = lambda off, items: ([False] * len(items), True)
        assert _lookup(adapter, [_key(1)]) == [True]
        assert _load(adapter, [_key(1)], [_obj(1 << 20, 0)]) == [False]
        assert dev.failed and dev.consecutive_errors >= 1
        # A failed device must not keep serving lookups from its stale index.
        assert _lookup(adapter, [_key(1)]) == [False]
    finally:
        adapter.close()


def test_run_cap_never_exceeds_segment(tmp_path):
    # Four 8 MiB objects do not fit one 32 MiB segment together; the cap
    # must split them into separate runs instead of shedding the store.
    adapter = KvlogL2Adapter(
        _config(_devices(tmp_path, 1, 4), stripe_unit_target_bytes=SEG)
    )
    try:
        keys = [_key(c) for c in range(4)]
        _store(adapter, keys, [_obj(8 << 20, c) for c in range(4)])
        out = [_obj(8 << 20, 0) for _ in keys]
        assert _load(adapter, keys, out) == [True] * 4
        assert adapter.report_status()["stats"]["shed"] == 0
        dev = adapter._devices[0]
        assert dev.consecutive_errors == 0 and not dev.failed
    finally:
        adapter.close()


def test_stalled_worker_does_not_block_other_ops(tmp_path):
    # Keep two ops in flight per device: a stalled op over the byte cap must
    # not stop a later op from running (A1).
    cfg = _config(
        _devices(tmp_path, 1, 4),
        io_threads_per_device=2,
        max_inflight_bytes_per_device=1 << 20,
    )
    adapter = KvlogL2Adapter(cfg)
    dev = adapter._devices[0]
    entered = threading.Event()
    gate = threading.Event()
    finished = threading.Event()

    def run():
        entered.set()
        gate.wait(10)
        return [True], False

    def done(results):
        finished.set()

    dev.submit(IoOp(2 << 20, 1, run, done), is_read=False)
    try:
        assert entered.wait(5)
        _store(adapter, [_key(1)], [_obj(8192, 1)])
        assert not finished.is_set()
    finally:
        gate.set()
        adapter.close()


def test_raising_done_callback_does_not_kill_worker(tmp_path):
    # M3: an exception from op.done must not kill the device worker.
    adapter = KvlogL2Adapter(
        _config(_devices(tmp_path, 1, 2), io_threads_per_device=1)
    )
    dev = adapter._devices[0]
    fired = threading.Event()

    def run():
        return [True], False

    def done(results):
        fired.set()
        raise RuntimeError("completion callback failed")

    dev.submit(IoOp(4096, 1, run, done), is_read=False)
    try:
        assert fired.wait(5)
        _store(adapter, [_key(1)], [_obj(8192, 1)])
        assert _lookup(adapter, [_key(1)]) == [True]
    finally:
        adapter.close()


def test_scan_error_marks_only_that_device_failed(tmp_path, monkeypatch):
    # Opening a device can succeed while its recovery scan hits EIO. That
    # device must be failed alone, not abort the whole adapter.
    paths = _devices(tmp_path, 2, 2)
    real = DeviceLog.scan

    def scan(self):
        if self.path == paths[0]:
            raise OSError(5, "EIO")
        return real(self)

    monkeypatch.setattr(DeviceLog, "scan", scan)
    adapter = KvlogL2Adapter(_config(paths))
    try:
        status = adapter.report_status()
        assert [d["failed"] for d in status["devices"]] == [True, False]
        # The failed device contributes no capacity.
        assert adapter.get_usage().total_capacity_bytes == 1 * 2 * SEG
        assert not adapter.supports_global_eviction
        keys = [_key(c) for c in range(4)]
        _store(adapter, keys, [_obj(1 << 20, c) for c in range(4)])
        assert {adapter._index[_ident(k)].dev for k in keys} == {1}
        assert _load(adapter, keys, [_obj(1 << 20, 0) for _ in keys]) == [True] * 4
    finally:
        adapter.close()


def test_write_landing_after_device_failure_is_retried(tmp_path):
    adapter = KvlogL2Adapter(
        _config(_devices(tmp_path, 2, 4), fail_threshold=1)
    )
    dev0 = adapter._devices[0]
    real = dev0.write_run

    def write_run(off, items, epoch):
        # The device dies while this write is already in flight.
        dev0.failed = True
        return real(off, items, epoch)

    dev0.write_run = write_run
    adapter._target = lambda key, ident, length: (0, 0)  # always device 0
    try:
        keys = [_key(c) for c in range(4)]
        _store(adapter, keys, [_obj(1 << 20, c) for c in range(4)])
        assert {adapter._index[_ident(k)].dev for k in keys} == {1}
        assert _lookup(adapter, keys) == [True] * 4
        assert _load(adapter, keys, [_obj(1 << 20, 0) for _ in keys]) == [True] * 4
    finally:
        adapter.close()


def test_full_device_keeps_error_streak(tmp_path):
    # A full device attempts no I/O, so its error streak must not reset.
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 2)))
    dev = adapter._devices[0]
    dev.allocate = lambda span, next_epoch: None
    dev.consecutive_errors = 3
    try:
        tid = adapter.submit_store_task([_key(1)], [_obj(4096, 1)])
        while (done := adapter.pop_completed_store_tasks()).get(tid) is None:
            _wait(adapter.get_store_event_fd())
        assert not done[tid].is_successful()
        assert dev.consecutive_errors == 3
        assert not dev.failed
    finally:
        adapter.close()


def test_usage_and_capacity_are_reported(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 2, 4)))
    try:
        usage = adapter.get_usage()
        assert usage.total_capacity_bytes == 2 * 4 * SEG
        assert usage.total_bytes_used == 0
        assert not adapter.supports_global_eviction
        keys = [_key(c) for c in range(3)]
        sizes = [4096, 70000, (1 << 20) + 7]
        _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
        usage = adapter.get_usage()
        assert usage.total_bytes_used == sum(sizes)
        assert 0.0 < usage.usage_fraction <= 1.0
        status = adapter.report_status()
        assert status["capacity_bytes"] == 2 * 4 * SEG
        assert status["bytes_used"] == sum(sizes)
    finally:
        adapter.close()


def test_write_aging_beats_a_dispatchable_read(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 2), write_age_ms=50))
    dev = adapter._devices[0]

    def noop_run():
        return [True], False

    try:
        with dev._cv:
            dev._stopping = True  # keep the workers out of the selection
            old = IoOp(4096, 1, noop_run, lambda r: None)
            old.t_enqueue = time.monotonic() - 1
            fresh = IoOp(4096, 1, noop_run, lambda r: None)
            fresh.t_enqueue = time.monotonic()
            dev._writes.append(old)
            dev._reads.append(fresh)
            queue, is_read = dev._pick()
            assert queue is dev._writes and is_read is False
            dev._writes.popleft()
            # A second aged write must not starve the read: after one aged
            # preemption, a read is owed.
            aged2 = IoOp(4096, 1, noop_run, lambda r: None)
            aged2.t_enqueue = time.monotonic() - 1
            dev._writes.append(aged2)
            queue, is_read = dev._pick()
            assert queue is dev._reads and is_read is True
            # With the read still queued, a fresh write does not preempt it.
            dev._writes.popleft()
            fresh.t_enqueue = time.monotonic()
            dev._writes.append(fresh)
            queue, is_read = dev._pick()
            assert queue is dev._reads and is_read is True
    finally:
        adapter.close()


def test_list_l2_keys_paginates_and_filters(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 2, 4)))
    try:
        keys = [_key(c) for c in range(7)]
        other = [
            ObjectKey(
                chunk_hash=hashlib.blake2b(
                    f"other:{c}".encode(), digest_size=32
                ).digest(),
                model_name="other",
                kv_rank=ObjectKey.ComputeKVRank(1, 0, 1, 0),
            )
            for c in range(3)
        ]
        sizes = [4096 + c for c in range(7)]
        _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
        _store(adapter, other, [_obj(8192, c) for c in range(3)])

        first = adapter.list_l2_keys(model_name="m", page_size=3)
        assert len(first.entries) == 3
        assert first.next_page_token is not None
        second = adapter.list_l2_keys(
            model_name="m", page_size=3, cursor=first.next_page_token
        )
        third = adapter.list_l2_keys(
            model_name="m", page_size=3, cursor=second.next_page_token
        )
        assert len(second.entries) == 3
        assert len(third.entries) == 1
        assert third.next_page_token is None
        listed = first.entries + second.entries + third.entries
        assert {e.key.chunk_hash_hex for e in listed} == {
            k.chunk_hash.hex() for k in keys
        }
        assert sorted(e.size_bytes for e in listed) == sorted(sizes)

        everything = adapter.list_l2_keys(page_size=100)
        assert len(everything.entries) == 10
        assert everything.next_page_token is None
        with pytest.raises(ValueError):
            adapter.list_l2_keys(page_size=0)
        with pytest.raises(ValueError):
            adapter.list_l2_keys(cursor="not-a-cursor")
    finally:
        adapter.close()


def test_psp_falls_back_on_a_suffix_lookup(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 4, 2)))
    try:
        rows = [[_key(c, r, 8) for c in range(4)] for r in range(8)]
        # Only one rank's row: the others are already in L1.
        assert not any(_lookup(adapter, rows[0]))
        _store(adapter, rows[0], [_obj(1 << 20, c) for c in range(4)])
        stats = adapter.report_status()["stats"]
        assert stats["psp_fallbacks"] >= 1
        assert stats["hint_misses"] >= 4
    finally:
        adapter.close()


def test_psp_falls_back_when_width_is_below_world_size(tmp_path):
    cfg = _config(_devices(tmp_path, 4, 2), stripe_width=2)
    adapter = KvlogL2Adapter(cfg)
    try:
        rows = [[_key(c, r, 8) for c in range(4)] for r in range(8)]
        flat = [k for row in rows for k in row]
        assert not any(_lookup(adapter, flat))
        _store(adapter, flat, [_obj(1 << 20, i) for i in range(len(flat))])
        stats = adapter.report_status()["stats"]
        assert stats["psp_fallbacks"] >= 1
        assert stats["hint_misses"] >= len(flat)
    finally:
        adapter.close()


def test_store_bytes_are_charged_once_per_run(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 4)))
    calls = []
    original = adapter._record_stored_bytes

    def record(keys, sizes):
        calls.append((len(keys), sum(sizes)))
        original(keys, sizes)

    adapter._record_stored_bytes = record
    try:
        keys = [_key(c) for c in range(4)]
        sizes = [4096 + c for c in range(4)]
        _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
        assert calls == [(4, sum(sizes))]
        assert adapter.get_usage().total_bytes_used == sum(sizes)
    finally:
        adapter.close()


def test_delete_writes_tombstones_to_every_device(tmp_path):
    paths = _devices(tmp_path, 2, 4)
    key = _key(1)
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, [key], [_obj(1 << 20, 1)])
    adapter.delete([key])
    adapter.close()
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, [key]) == [False]
        # Every device carries the delete, so no device's older copy can
        # outlive its record after restart.
        for dev in adapter._devices:
            assert any(seg.deletes for seg in dev.segments)
    finally:
        adapter.close()


def test_delete_is_durable_across_restart(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    keys = [_key(1)]
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(1 << 20, 1)])
    adapter.delete(keys)
    assert _lookup(adapter, keys) == [False]
    adapter.close()

    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [False]
        assert adapter.report_status()["stats"]["deleted_tombstoned"] == 0
    finally:
        adapter.close()


def test_restore_after_delete_wins_over_the_tombstone(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    key = _key(1)
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, [key], [_obj(1 << 20, 1)])
    adapter.delete([key])
    _store(adapter, [key], [_obj(1 << 20, 2)])
    adapter.close()

    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, [key]) == [True]
        out = _obj(1 << 20, 0)
        assert _load(adapter, [key], [out]) == [True]
        assert torch.equal(out.raw_data, _obj(1 << 20, 2).raw_data)
    finally:
        adapter.close()


def test_corrupt_tombstone_does_not_delete(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    key = _key(1)
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, [key], [_obj(1 << 20, 1)])
    adapter.delete([key])
    adapter.close()
    # Break the tombstone's checksum on disk. A blind recovery would apply
    # it anyway; a validated one must ignore it and keep the object.
    with open(paths[0], "r+b") as f:
        data = f.read()
        pos = data.find(b"KVLOGDL1")
        assert pos > 0
        f.seek(pos + 66 + 2)  # inside the CRC, after the 66-byte body
        f.write(b"\xff\xff")
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, [key]) == [True]
    finally:
        adapter.close()


def test_batch_delete_updates_usage(tmp_path):
    paths = _devices(tmp_path, 1, 8)
    adapter = KvlogL2Adapter(_config(paths))
    try:
        keys = [_key(c) for c in range(10)]
        sizes = [4096 + c for c in range(10)]
        _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
        before = adapter.get_usage().total_bytes_used
        assert before == sum(sizes)
        adapter.delete(keys[:5])
        after = adapter.get_usage().total_bytes_used
        assert after == sum(sizes[5:])
        adapter.close()

        adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
        assert _lookup(adapter, keys) == [False] * 5 + [True] * 5
        assert adapter.get_usage().total_bytes_used == sum(sizes[5:])
    finally:
        adapter.close()


def test_tombstone_segment_is_sealed_after_reopen(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    key = _key(1)
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, [key], [_obj(1 << 20, 1)])
    adapter.delete([key])
    adapter.close()
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert any(seg.deletes for seg in adapter._devices[0].segments)
        assert any(
            seg.deletes and seg.state == 2  # SEALED
            for seg in adapter._devices[0].segments
        )
    finally:
        adapter.close()


def test_scan_resyncs_past_a_torn_header(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    keys = [_key(c) for c in range(3)]
    adapter = KvlogL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(1 << 20, c) for c in range(3)])
    lost = adapter._index[_ident(keys[1])]
    hdr_off = adapter._devices[0].segment_offset(lost.seg) + lost.off
    adapter.close()
    with open(paths[0], "r+b") as f:
        f.seek(hdr_off)
        f.write(b"\xff" * 16)  # non-zero garbage: resync, do not stop
        # Simulate a crash: the device was not closed cleanly, so recovery
        # must resync past the torn header.
        f.seek(2 * 64 * 1024)
        f.write(b"\0" * 8)
    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [True, False, True]
        assert adapter._devices[0].scan_resyncs > 0
        out = _obj(1 << 20, 0)
        assert _load(adapter, [keys[2]], [out]) == [True]
        assert torch.equal(out.raw_data, _obj(1 << 20, 2).raw_data)
    finally:
        adapter.close()


def test_reclaim_skips_a_gang_with_a_locked_sibling(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 4)))
    try:
        keys = [_key(1, 0, 2), _key(1, 1, 2)]  # one chunk, two ranks
        _store(adapter, keys, [_obj(1 << 20, 0), _obj(1 << 20, 1)])
        assert _lookup(adapter, [keys[1]]) == [True]  # locks the sibling
        with adapter._lock:
            blocked = [False]
            dropped = adapter._drop_locked(
                [_ident(keys[0])], with_gang=True, blocked=blocked
            )
        assert blocked[0] and not dropped
        assert _ident(keys[0]) in adapter._index
        assert _ident(keys[1]) in adapter._index
        adapter.submit_unlock([keys[1]])
    finally:
        adapter.close()


def test_release_failure_keeps_the_segment_allocatable_once(tmp_path, monkeypatch):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 2)))
    dev = adapter._devices[0]
    real = os.pwritev

    def boom(fd, iov, off):
        if fd == dev.fd and bytes(iov[0][:16]) == bytes(16):
            raise OSError(5, "EIO")
        return real(fd, iov, off)

    monkeypatch.setattr(os, "pwritev", boom)
    try:
        placed = dev.allocate(4096, lambda: 1)
        assert placed is not None
        seg = placed[0]
        dev.write_done(seg)
        assert dev.release(seg) is False
        assert seg not in dev.free
        assert dev.release_failures == 1
    finally:
        adapter.close()


def test_released_segment_is_not_resurrected(tmp_path):
    # release() must invalidate the segment on disk, or a restart recovers
    # every object that eviction or delete removed from the index.
    paths = _devices(tmp_path, 1, 4)
    adapter = KvlogL2Adapter(_config(paths))
    keys = [_key(1), _key(2)]
    _store(adapter, keys, [_obj(20 << 20, 1), _obj(20 << 20, 2)])
    first = adapter._index[_ident(keys[0])]
    second = adapter._index[_ident(keys[1])]
    assert first.seg != second.seg  # the first 20 MiB object sealed its segment
    adapter.delete([keys[0]])
    adapter._devices[0].release(first.seg)
    adapter.close()

    adapter = KvlogL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [False, True]
        assert _load(adapter, [keys[1]], [_obj(20 << 20, 0)]) == [True]
    finally:
        adapter.close()


def test_one_unopenable_device_does_not_abort_pool(tmp_path):
    # design 7.9: a namespace that fails to open is failed alone; the rest
    # of the pool keeps serving.
    paths = _devices(tmp_path, 1, 2)
    missing = str(tmp_path / "missing")
    adapter = KvlogL2Adapter(_config(paths + [missing]))
    try:
        status = adapter.report_status()
        assert [d["failed"] for d in status["devices"]] == [False, True]
        assert status["is_healthy"]
        keys = [_key(c) for c in range(6)]
        _store(adapter, keys, [_obj(1 << 20, c) for c in range(6)])
        assert {adapter._index[_ident(k)].dev for k in keys} == {0}
        out = [_obj(1 << 20, 0) for _ in keys]
        assert _load(adapter, keys, out) == [True] * 6
    finally:
        adapter.close()


def _span(items, adapter) -> int:
    return sum(object_span(it.length, adapter._cfg.align_bytes) for it in items)


def test_run_building_coalesces_and_respects_caps(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 2, 4)))
    calls = []
    try:
        for dev in adapter._devices:
            real_write = dev.write_run
            real_read = dev.read_run

            def write_run(off, items, *a, real=real_write, calls=calls, **kw):
                calls.append(("w", len(items), _span(items, adapter)))
                return real(off, items, *a, **kw)

            def read_run(off, items, real=real_read, calls=calls):
                calls.append(("r", len(items), _span(items, adapter)))
                return real(off, items)

            dev.write_run = write_run
            dev.read_run = read_run
        keys = [_key(c) for c in range(24)]
        # The lookup records chain positions, so the store can stripe.
        assert not any(_lookup(adapter, keys))
        _store(adapter, keys, [_obj(1 << 20, c) for c in range(24)])
        out = [_obj(1 << 20, 0) for _ in keys]
        assert _load(adapter, keys, out) == [True] * 24
        writes = [c for c in calls if c[0] == "w"]
        reads = [c for c in calls if c[0] == "r"]
        for kind, kind_calls in (("w", writes), ("r", reads)):
            assert sum(c[1] for c in kind_calls) == 24, kind
            assert len(kind_calls) < 24, kind
            for _, count, span in kind_calls:
                assert count <= MAX_RUN_OBJECTS
                assert span <= adapter._run_cap
    finally:
        adapter.close()


def test_tombstone_segment_safe_with_no_older_records(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 4)))
    try:
        key = _key(1)
        _store(adapter, [key], [_obj(1 << 20, 1)])
        adapter.delete([key])
        dev = adapter._devices[0]
        tomb = [i for i, state in enumerate(dev.segments) if state.deletes]
        assert tomb
        assert adapter._tombstone_segment_safe(dev, tomb[0])
    finally:
        adapter.close()


def test_tombstone_segment_unsafe_with_older_copy_elsewhere(tmp_path):
    adapter = KvlogL2Adapter(_config(_devices(tmp_path, 1, 8)))
    try:
        keys = [_key(c) for c in range(3)]
        _store(adapter, keys, [_obj(20 << 20, c) for c in range(3)])
        adapter.delete([keys[0]])
        dev = adapter._devices[0]
        tomb = [i for i, state in enumerate(dev.segments) if state.deletes]
        assert tomb
        # The first object lives in an older segment, so the tombstone
        # segment cannot be reclaimed yet.
        assert not adapter._tombstone_segment_safe(dev, tomb[0])
    finally:
        adapter.close()
