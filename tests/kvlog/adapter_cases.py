# SPDX-License-Identifier: Apache-2.0
"""Shared kvlog adapter helpers and public-API cases.

``test_native_adapter.py`` collects the cases; they use only the L2 API.
"""

# Standard
import hashlib
import os
import select

# Third Party
from lmcache.v1.distributed.api import ObjectKey
from lmcache.v1.distributed.internal_api import L2AdapterListener
from lmcache.v1.memory_management import (
    MemoryFormat,
    MemoryObjMetadata,
    TensorMemoryObj,
)
from lmcache.v1.platform import consume_fd
import pytest
import torch

# First Party
from lmcache_l2_plugins.kvlog import KvlogL2AdapterConfig, KvlogNativeL2Adapter

SEG = 32 << 20
DATA_START = 32 << 20  # the two superblock copies, then the segments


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
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 4, 4)))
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


def test_hash_placement_is_available_for_comparison(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 3, 4), placement="hash"))
    try:
        keys = [_key(c) for c in range(6)]
        _store(adapter, keys, [_obj(8192, c) for c in range(6)])
        assert _lookup(adapter, keys) == [True] * 6
    finally:
        adapter.close()


def test_recovery_restores_index_and_data(tmp_path):
    paths = _devices(tmp_path, 2, 4)
    keys = [_key(c) for c in range(6)]
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(70000, c) for c in range(6)])
    adapter.close()

    rec = _Recorder()
    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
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
        KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    KvlogNativeL2Adapter(_config(paths)).close()
    with pytest.raises(ValueError, match="pool"):
        KvlogNativeL2Adapter(_config(paths, pool_name="other"))


def test_reclaim_drops_oldest_segments_with_whole_gangs(tmp_path):
    cfg = _config(
        _devices(tmp_path, 2, 4),
        reclaim_low_watermark=0.3,
        reclaim_high_watermark=0.6,
        placement="hash",
    )
    adapter = KvlogNativeL2Adapter(cfg)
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


@pytest.mark.skipif(not hasattr(os, "O_DIRECT"), reason="needs O_DIRECT")
def test_odirect_round_trip_when_supported(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    try:
        adapter = KvlogNativeL2Adapter(_config(paths, use_odirect=True))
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


def test_listener_registered_after_recovery_sees_keys(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, [_key(c) for c in range(3)], [_obj(8192, c) for c in range(3)])
    adapter.close()
    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        rec = _Recorder()
        adapter.register_listener(rec)
        assert {k.chunk_hash for k in rec.stored} == {
            _key(c).chunk_hash for c in range(3)
        }
    finally:
        adapter.close()


def test_runs_coalesce_small_objects(tmp_path):
    # 1 MiB objects with an 8 MiB stripe unit: each device gets runs of up
    # to 8 contiguous objects, written and read in one request each.
    cfg = _config(_devices(tmp_path, 2, 4))
    adapter = KvlogNativeL2Adapter(cfg)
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
    KvlogNativeL2Adapter(_config(paths)).close()
    with pytest.raises(ValueError, match="formatted for"):
        KvlogNativeL2Adapter(_config(paths, capacity_bytes=DATA_START + 2 * SEG))


def test_objects_larger_than_inflight_cap_complete(tmp_path):
    cfg = _config(_devices(tmp_path, 1, 2), max_inflight_bytes_per_device=1 << 20)
    adapter = KvlogNativeL2Adapter(cfg)
    try:
        keys = [_key(c) for c in range(4)]
        _store(adapter, keys, [_obj(3 << 20, c) for c in range(4)])
        assert _load(adapter, keys, [_obj(3 << 20, 0) for _ in keys]) == [True] * 4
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
    adapter = KvlogNativeL2Adapter(_config(paths, segment_bytes=seg))
    try:
        keys = [_key(1), _key(2)]
        _store(adapter, keys, [_obj(80 << 20, 1), _obj(80 << 20, 2)])
        out = [_obj(80 << 20, 0), _obj(80 << 20, 0)]
        assert _load(adapter, keys, out) == [True, True]
        assert torch.equal(out[1].raw_data, _obj(80 << 20, 2).raw_data)
    finally:
        adapter.close()


def test_failing_listener_does_not_lose_results(tmp_path):
    class Boom(_Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            raise RuntimeError("listener failure")

        def on_l2_keys_accessed(self, keys):
            raise RuntimeError("listener failure")

    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 1, 2)))
    adapter.register_listener(Boom())
    try:
        _store(adapter, [_key(1)], [_obj(8192, 1)])
        assert _lookup(adapter, [_key(1)]) == [True]
        assert _load(adapter, [_key(1)], [_obj(8192, 0)]) == [True]
    finally:
        adapter.close()


def test_usage_and_capacity_are_reported(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 2, 4)))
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


def test_list_l2_keys_paginates_and_filters(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 2, 4)))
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
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 4, 2)))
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
    adapter = KvlogNativeL2Adapter(cfg)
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


def test_delete_is_durable_across_restart(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    keys = [_key(1)]
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(1 << 20, 1)])
    adapter.delete(keys)
    assert _lookup(adapter, keys) == [False]
    adapter.close()

    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [False]
        assert adapter.report_status()["stats"]["deleted_tombstoned"] == 0
    finally:
        adapter.close()


def test_restore_after_delete_wins_over_the_tombstone(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    key = _key(1)
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, [key], [_obj(1 << 20, 1)])
    adapter.delete([key])
    _store(adapter, [key], [_obj(1 << 20, 2)])
    adapter.close()

    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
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
    adapter = KvlogNativeL2Adapter(_config(paths))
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
    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, [key]) == [True]
    finally:
        adapter.close()


def test_batch_delete_updates_usage(tmp_path):
    paths = _devices(tmp_path, 1, 8)
    adapter = KvlogNativeL2Adapter(_config(paths))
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

        adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
        assert _lookup(adapter, keys) == [False] * 5 + [True] * 5
        assert adapter.get_usage().total_bytes_used == sum(sizes[5:])
    finally:
        adapter.close()
