# SPDX-License-Identifier: Apache-2.0
"""The kvlog adapter shell over the Rust engine.

The public-API cases in ``adapter_cases.py`` are collected here; the rest
check the shell contract (``native-port.md`` section 1) through status,
lookups, listener events and device files. Engine internals (placement
helpers, device queue, reclaim and failure seams) are tested in
``rust/kvlog_native/src/engine/tests.rs`` and ``device.rs``.
"""

# Standard
from importlib import util
from pathlib import Path
import gc
import mmap
import os
import resource
import threading
import time
import weakref

# Third Party
from lmcache.v1.distributed.key_codec import encode_storage_key
from lmcache.v1.distributed.l2_adapters import create_l2_adapter
from lmcache.v1.distributed.l2_adapters.plugin_l2_adapter import PluginL2AdapterConfig
import pytest
import torch

pytest.importorskip("kvlog_native")

# Third Party
from kvlog_native import NativeEngine  # noqa: E402

# First Party
from lmcache_l2_plugins.kvlog.native_adapter import KvlogNativeL2Adapter  # noqa: E402

_spec = util.spec_from_file_location(
    "kvlog_native_shell_cases", Path(__file__).with_name("adapter_cases.py")
)
py = util.module_from_spec(_spec)
_spec.loader.exec_module(py)

SEG = py.SEG
CLEAN_MARKER_OFF = 128 << 10
_devices, _config, _key, _obj = py._devices, py._config, py._key, py._obj
_store, _lookup, _load, _wait = py._store, py._lookup, py._load, py._wait

# Reused unchanged: they use only the public L2 API.
test_config_rejects_bad_values = py.test_config_rejects_bad_values
test_round_trip_with_unaligned_sizes = py.test_round_trip_with_unaligned_sizes
test_hash_placement_is_available_for_comparison = (
    py.test_hash_placement_is_available_for_comparison
)
test_recovery_restores_index_and_data = py.test_recovery_restores_index_and_data
test_refuses_unformatted_or_foreign_devices = (
    py.test_refuses_unformatted_or_foreign_devices
)
test_reclaim_drops_oldest_segments_with_whole_gangs = (
    py.test_reclaim_drops_oldest_segments_with_whole_gangs
)
test_odirect_round_trip_when_supported = py.test_odirect_round_trip_when_supported
test_listener_registered_after_recovery_sees_keys = (
    py.test_listener_registered_after_recovery_sees_keys
)
test_runs_coalesce_small_objects = py.test_runs_coalesce_small_objects
test_geometry_larger_than_capacity_is_refused = (
    py.test_geometry_larger_than_capacity_is_refused
)
test_objects_larger_than_inflight_cap_complete = (
    py.test_objects_larger_than_inflight_cap_complete
)
test_object_larger_than_a_run_but_within_a_segment_is_stored = (
    py.test_object_larger_than_a_run_but_within_a_segment_is_stored
)
test_failing_listener_does_not_lose_results = (
    py.test_failing_listener_does_not_lose_results
)
test_usage_and_capacity_are_reported = py.test_usage_and_capacity_are_reported
test_list_l2_keys_paginates_and_filters = py.test_list_l2_keys_paginates_and_filters
test_psp_falls_back_on_a_suffix_lookup = py.test_psp_falls_back_on_a_suffix_lookup
test_psp_falls_back_when_width_is_below_world_size = (
    py.test_psp_falls_back_when_width_is_below_world_size
)
test_delete_is_durable_across_restart = py.test_delete_is_durable_across_restart
test_restore_after_delete_wins_over_the_tombstone = (
    py.test_restore_after_delete_wins_over_the_tombstone
)
test_corrupt_tombstone_does_not_delete = py.test_corrupt_tombstone_does_not_delete
test_batch_delete_updates_usage = py.test_batch_delete_updates_usage


def _locate(paths, keys) -> list[tuple[int, int]]:
    """(device, record header offset) of each key, found in the files."""
    found: dict[int, tuple[int, int]] = {}
    for dev, path in enumerate(paths):
        if not os.path.exists(path):
            continue
        with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, prot=mmap.PROT_READ) as m:
            for i, key in enumerate(keys):
                pos = m.find(encode_storage_key(key).encode())
                if pos >= 0:
                    assert i not in found, "key recorded on two devices"
                    # The key sits in the 4 KiB header; records are aligned.
                    found[i] = (dev, pos - pos % 4096)
    return [found[i] for i in range(len(keys))]


def _corrupt(path: str, off: int, data: bytes) -> None:
    with open(path, "r+b") as f:
        f.seek(off)
        f.write(data)


class _Events(py._Recorder):
    def __init__(self) -> None:
        super().__init__()
        self.accessed = []
        self.stored_batches = []

    def on_l2_keys_stored(self, keys, sizes):
        super().on_l2_keys_stored(keys, sizes)
        self.stored_batches.append((list(keys), list(sizes)))

    def on_l2_keys_accessed(self, keys):
        self.accessed.extend(keys)


# ----------------------------------------------------------------------
# Ported to observable behaviour
# ----------------------------------------------------------------------


def test_prefix_striped_placement_balances_any_prefix(tmp_path):
    n, chunks, world = 4, 8, 2
    paths = _devices(tmp_path, n, 4)
    adapter = KvlogNativeL2Adapter(_config(paths, stripe_unit_target_bytes=1))
    rows = [[_key(c, r, world) for c in range(chunks)] for r in range(world)]
    try:
        assert not any(_lookup(adapter, rows[0] + rows[1]))
        for r in range(world):
            _store(adapter, rows[r], [_obj(4096, c) for c in range(chunks)])
        assert adapter.report_status()["stats"]["hint_hits"] == chunks * world
    finally:
        adapter.close()
    flat = [(c, r) for r in range(world) for c in range(chunks)]
    where = _locate(paths, [rows[r][c] for c, r in flat])
    placed = {cr: dev for cr, (dev, _) in zip(flat, where, strict=True)}
    for depth in range(1, chunks + 1):
        load = [0] * n
        for c in range(depth):
            for r in range(world):
                load[placed[(c, r)]] += 1
        assert max(load) - min(load) <= 1


def test_stripe_width_limits_devices_per_chain(tmp_path):
    paths = _devices(tmp_path, 6, 4)
    cfg = _config(paths, stripe_width=3, stripe_unit_target_bytes=1)
    adapter = KvlogNativeL2Adapter(cfg)
    keys = [_key(c) for c in range(12)]
    try:
        assert not any(_lookup(adapter, keys))
        _store(adapter, keys, [_obj(4096, c) for c in range(12)])
        assert adapter.report_status()["stripe_width"] == 3
    finally:
        adapter.close()
    assert len({dev for dev, _ in _locate(paths, keys)}) == 3


def test_shed_store_reports_failure(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 1, 2)))
    try:
        # A 40 MiB object never fits a 32 MiB segment: rejected at submit,
        # not an I/O error, so the device stays healthy and untouched.
        objs = [_obj(40 << 20, 1)]  # byte_array does not own the memory
        tid = adapter.submit_store_task([_key(1)], objs)
        while (done := adapter.pop_completed_store_tasks()).get(tid) is None:
            _wait(adapter.get_store_event_fd())
        assert not done[tid].is_successful()
        status = adapter.report_status()
        assert status["stats"]["store_failures"] == 1
        assert status["stats"]["shed"] == 0
        dev = status["devices"][0]
        assert not dev["failed"] and dev["bytes_written"] == 0
        assert (dev["queued_reads"], dev["queued_writes"]) == (0, 0)
        assert _lookup(adapter, [_key(1)]) == [False]
    finally:
        adapter.close()


def test_first_load_after_recovery_drops_torn_object(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    keys = [_key(1), _key(2)]
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(1 << 20, 1), _obj(1 << 20, 2)])
    adapter.close()
    (_, hdr), _ = _locate(paths, keys)
    _corrupt(paths[0], hdr + 4096 + 100, b"\xff" * 16)
    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [True, True]
        out = [_obj(1 << 20, 0), _obj(1 << 20, 0)]
        assert _load(adapter, keys, out) == [False, True]
        adapter.submit_unlock(keys)
        assert torch.equal(out[1].raw_data, _obj(1 << 20, 2).raw_data)
        assert _lookup(adapter, keys) == [False, True]
        assert _load(adapter, keys[1:], [_obj(1 << 20, 0)]) == [True]
        assert adapter.report_status()["stats"]["torn_dropped"] == 1
    finally:
        adapter.close()


def test_verify_payload_on_read_catches_corruption(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogNativeL2Adapter(
        _config(paths, verify_payload_on_read=True, fail_threshold=1)
    )
    try:
        _store(adapter, [_key(1)], [_obj(1 << 20, 1)])
        ((_, hdr),) = _locate(paths, [_key(1)])
        _corrupt(paths[0], hdr + 4096 + 100, b"\xff" * 16)
        assert _lookup(adapter, [_key(1)]) == [True]
        assert _load(adapter, [_key(1)], [_obj(1 << 20, 0)]) == [False]
        # A payload that fails its check is not an I/O error.
        assert not adapter.report_status()["devices"][0]["failed"]
    finally:
        adapter.close()


def test_lost_header_after_crash_is_a_miss(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    keys = [_key(c) for c in range(3)]
    sizes = [(1 << 20) + 7, 4096 * 5, 70000]
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
    adapter.close()
    _, _, (_, hdr) = _locate(paths, keys)
    _corrupt(paths[0], hdr, b"\0" * 4096)
    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, keys) == [True, True, False]
        out = [_obj(s, 0) for s in sizes[:2]]
        assert _load(adapter, keys[:2], out) == [True, True]
        assert torch.equal(out[1].raw_data, _obj(sizes[1], 1).raw_data)
    finally:
        adapter.close()


def test_store_sheds_and_fails_when_no_device_can_take_it(tmp_path):
    missing = [str(tmp_path / "gone0"), str(tmp_path / "gone1")]
    adapter = KvlogNativeL2Adapter(_config(missing))
    try:
        objs = [_obj(4096, 1)]  # byte_array does not own the memory
        tid = adapter.submit_store_task([_key(1)], objs)
        while (done := adapter.pop_completed_store_tasks()).get(tid) is None:
            _wait(adapter.get_store_event_fd())
        assert not done[tid].is_successful()
        status = adapter.report_status()
        assert status["stats"]["shed"] == 1
        assert status["is_healthy"] is False
    finally:
        adapter.close()


def test_run_cap_never_exceeds_segment(tmp_path):
    adapter = KvlogNativeL2Adapter(
        _config(_devices(tmp_path, 1, 4), stripe_unit_target_bytes=SEG)
    )
    try:
        keys = [_key(c) for c in range(4)]
        _store(adapter, keys, [_obj(8 << 20, c) for c in range(4)])
        assert _load(adapter, keys, [_obj(8 << 20, 0) for _ in keys]) == [True] * 4
        status = adapter.report_status()
        assert status["stats"]["shed"] == 0
        assert not status["devices"][0]["failed"]
    finally:
        adapter.close()


def test_store_bytes_are_charged_once_per_run(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 1, 4)))
    rec = _Events()
    adapter.register_listener(rec)
    try:
        keys = [_key(c) for c in range(4)]
        sizes = [4096 + c for c in range(4)]
        _store(adapter, keys, [_obj(s, c) for c, s in enumerate(sizes)])
        assert [(len(k), sum(s)) for k, s in rec.stored_batches] == [(4, sum(sizes))]
        assert adapter.get_usage().total_bytes_used == sum(sizes)
    finally:
        adapter.close()


def test_delete_writes_tombstones_to_every_device(tmp_path):
    paths = _devices(tmp_path, 2, 4)
    key = _key(1)
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, [key], [_obj(1 << 20, 1)])
    adapter.delete([key])
    adapter.close()
    for path in paths:
        with open(path, "rb") as f:
            assert b"KVLOGDL1" in f.read()
    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, [key]) == [False]
    finally:
        adapter.close()


def test_delete_of_one_rank_leaves_its_gang(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 1, 4)))
    rec = _Events()
    adapter.register_listener(rec)
    try:
        keys = [_key(1, 0, 2), _key(1, 1, 2)]  # one chunk, two ranks
        _store(adapter, keys, [_obj(1 << 20, 0), _obj(1 << 20, 1)])
        adapter.delete([keys[0]])
        assert rec.deleted == [keys[0]]
        assert _lookup(adapter, keys) == [False, True]
        out = _obj(1 << 20, 0)
        assert _load(adapter, keys[1:], [out]) == [True]
        assert torch.equal(out.raw_data, _obj(1 << 20, 1).raw_data)
    finally:
        adapter.close()


def test_scan_resyncs_past_a_torn_header(tmp_path):
    paths = _devices(tmp_path, 1, 4)
    keys = [_key(c) for c in range(3)]
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, keys, [_obj(1 << 20, c) for c in range(3)])
    adapter.close()
    _, (_, hdr), _ = _locate(paths, keys)
    _corrupt(paths[0], hdr, b"\xff" * 16)  # garbage: resync, do not stop
    _corrupt(paths[0], CLEAN_MARKER_OFF, b"\0" * 8)  # a crash: no clean marker
    for _ in range(2):
        # The torn header stays on disk, so the second open must resync too.
        adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
        try:
            assert _lookup(adapter, keys) == [True, False, True]
            out = _obj(1 << 20, 0)
            assert _load(adapter, [keys[2]], [out]) == [True]
            assert torch.equal(out.raw_data, _obj(1 << 20, 2).raw_data)
        finally:
            adapter.close()


def test_one_unopenable_device_does_not_abort_pool(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    paths.append(str(tmp_path / "missing"))
    adapter = KvlogNativeL2Adapter(_config(paths))
    keys = [_key(c) for c in range(6)]
    try:
        status = adapter.report_status()
        assert [d["failed"] for d in status["devices"]] == [False, True]
        assert status["is_healthy"]
        # The failed slot contributes no capacity.
        assert adapter.get_usage().total_capacity_bytes == 2 * SEG
        assert not adapter.supports_global_eviction
        _store(adapter, keys, [_obj(1 << 20, c) for c in range(6)])
        out = [_obj(1 << 20, 0) for _ in keys]
        assert _load(adapter, keys, out) == [True] * 6
    finally:
        adapter.close()
    assert {dev for dev, _ in _locate(paths, keys)} == {0}


def test_loads_through_lmcache_plugin_loader(tmp_path):
    paths = _devices(tmp_path, 2, 2)
    config = PluginL2AdapterConfig.from_dict(
        {
            "module_path": "lmcache_l2_plugins.kvlog.native_adapter",
            "class_name": "KvlogNativeL2Adapter",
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
        assert isinstance(adapter, KvlogNativeL2Adapter)
        fds = {
            adapter.get_store_event_fd(),
            adapter.get_lookup_and_lock_event_fd(),
            adapter.get_load_event_fd(),
        }
        assert len(fds) == 3
        _store(adapter, [_key(1)], [_obj(4096, 1)])
        assert _lookup(adapter, [_key(1)]) == [True]
    finally:
        adapter.close()


# ----------------------------------------------------------------------
# Shell contract (native-port.md section 1)
# ----------------------------------------------------------------------


def test_notifications_precede_results(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 2, 4)))
    rec = _Events()
    adapter.register_listener(rec)
    stop = threading.Event()

    def drain():
        # Another controller thread polling must not steal the event and
        # let a result out before its notification.
        while not stop.is_set():
            adapter.query_lookup_and_lock_result(-1)

    poller = threading.Thread(target=drain)
    poller.start()
    try:
        for c in range(20):
            keys = [_key(c), _key(1000 + c)]
            # byte_array does not own the memory: keep it until the result.
            objs = [_obj(4096, 0), _obj(4096, 1)]
            tid = adapter.submit_store_task(keys, objs)
            while (done := adapter.pop_completed_store_tasks()).get(tid) is None:
                _wait(adapter.get_store_event_fd())
            assert done[tid].is_successful()
            assert set(keys) <= set(rec.stored)
        keys = [_key(c) for c in range(20)]
        assert _lookup(adapter, keys) == [True] * 20
        objs = [_obj(4096, 0) for _ in keys]  # kept until the result
        tid = adapter.submit_load_task(keys, objs)
        while (bitmap := adapter.query_load_result(tid)) is None:
            _wait(adapter.get_load_event_fd())
        assert bitmap.popcount() == 20
        assert set(keys) <= set(rec.accessed)
        adapter.submit_unlock(keys)
        rec.accessed.clear()
        adapter.submit_touch(keys[:3])
        assert rec.accessed == keys[:3]
        used = adapter.get_usage().total_bytes_used
        adapter.delete(keys[:5])
        # Deleted is announced, and uncharged, before delete returns.
        assert set(rec.deleted) == set(keys[:5])
        assert adapter.get_usage().total_bytes_used == used - 5 * 4096
    finally:
        stop.set()
        poller.join()
        adapter.close()


class _Name:
    """A caller's key object for the engine's ``names``; weakly referable."""

    def __init__(self, raw: bytes) -> None:
        self.raw = raw


def _engine(tmp_path) -> NativeEngine:
    return NativeEngine(
        "test",
        _devices(tmp_path, 1, 4),
        format_if_empty=True,
        segment_bytes=SEG,
        use_odirect=False,
        io_threads_per_device=2,
    )


def _raw(chunk: int) -> bytes:
    return encode_storage_key(_key(chunk)).encode()


def _bufs(n: int) -> tuple[list, list]:
    objs = [_obj(4096, i) for i in range(n)]
    return objs, [o.byte_array.cast("B") for o in objs]


def _result(pop, tid: int):
    """Pop results until ``tid``'s; returns it."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        for r in pop():
            if r[0] == tid:
                return r
        time.sleep(0.001)
    raise AssertionError(f"task {tid} never finished")


def test_task_events_carry_the_callers_names(tmp_path):
    # Store and load events name the task's own key objects, at the
    # positions the engine reports (an in-task duplicate and a miss
    # included); touches still carry storage keys.
    eng = _engine(tmp_path)
    try:
        raws = [_raw(0), _raw(1), _raw(0), _raw(2)]
        names = [_Name(r) for r in raws]
        objs, bufs = _bufs(4)
        tid = eng.submit_store(raws, bufs, names)
        assert _result(eng.pop_store_results, tid)[1]
        [(kind, keys, sizes, named)] = eng.pop_events()
        assert (kind, sizes, named) == ("stored", [4096] * 3, True)
        assert sorted(map(id, keys)) == sorted(map(id, [names[0], names[1], names[3]]))
        probe = [_raw(9), _raw(2), _raw(0)]
        names = [_Name(r) for r in probe]
        objs, bufs = _bufs(3)
        tid = eng.submit_load(probe, bufs, names)
        assert _result(eng.pop_load_results, tid)[1] == [False, True, True]
        eng.touch([_raw(1)])
        [(kind, keys, sizes, named), touched] = eng.pop_events()
        assert (kind, sizes, named) == ("accessed", [], True)
        assert sorted(map(id, keys)) == sorted(map(id, names[1:]))
        assert touched == ("accessed", [_raw(1)], [], False)
    finally:
        eng.close()


def test_task_names_are_released(tmp_path):
    eng = _engine(tmp_path)
    refs = []

    def submit(submit, raws):
        names = [_Name(r) for r in raws]
        refs.extend(weakref.ref(n) for n in names)
        objs, bufs = _bufs(len(raws))
        return submit(raws, bufs, names), objs

    def released() -> bool:
        gc.collect()
        return all(r() is None for r in refs)

    try:
        # Result and event popped.
        tid, _objs = submit(eng.submit_store, [_raw(0), _raw(1)])
        _result(eng.pop_store_results, tid)
        eng.pop_events()
        assert released()
        # Event popped, result never popped.
        tid, _objs = submit(eng.submit_load, [_raw(0)])
        deadline = time.monotonic() + 30
        while not eng.pop_events():
            assert time.monotonic() < deadline
            time.sleep(0.001)
        assert released()
        eng.pop_load_results()
        # No event: a load that misses, a store that fails.
        tid, _objs = submit(eng.submit_load, [_raw(7)])
        assert _result(eng.pop_load_results, tid)[1] == [False]
        tid, _objs = submit(eng.submit_store, [b"not a storage key"])
        assert not _result(eng.pop_store_results, tid)[1]
        assert eng.pop_events() == []
        assert released()
        # Close drops names whose task never reported back; an event popped
        # after that carries storage keys.
        submit(eng.submit_load, [_raw(8)])
        tid, _objs = submit(eng.submit_store, [_raw(3)])
        _result(eng.pop_store_results, tid)
    finally:
        eng.close()
    assert released()
    assert eng.pop_events() == [("stored", [_raw(3)], [4096], False)]


def test_listeners_get_the_callers_keys(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 1, 4)))
    rec = _Events()
    adapter.register_listener(rec)
    try:
        keys = [_key(1), _key(2)]
        _store(adapter, keys, [_obj(4096, 0), _obj(4096, 1)])
        assert sorted(map(id, rec.stored)) == sorted(map(id, keys))
        probe = [_key(1), _key(2)]
        assert _load(adapter, probe, [_obj(4096, 0), _obj(4096, 0)]) == [True] * 2
        assert sorted(map(id, rec.accessed)) == sorted(map(id, probe))
        adapter.delete([_key(1)])
        assert rec.deleted == [keys[0]]
    finally:
        adapter.close()


def test_eventfds_signal_each_completion(tmp_path):
    adapter = KvlogNativeL2Adapter(_config(_devices(tmp_path, 1, 2)))
    try:
        objs = [_obj(4096, 1)]  # byte_array does not own the memory
        tid = adapter.submit_store_task([_key(1)], objs)
        _wait(adapter.get_store_event_fd())
        assert adapter.pop_completed_store_tasks()[tid].is_successful()
        tid = adapter.submit_lookup_and_lock_task([_key(1)], {})
        _wait(adapter.get_lookup_and_lock_event_fd())
        assert adapter.query_lookup_and_lock_result(tid).test(0)
        assert adapter.query_lookup_and_lock_result(tid) is None
        objs = [_obj(4096, 0)]  # kept until the result
        tid = adapter.submit_load_task([_key(1)], objs)
        _wait(adapter.get_load_event_fd())
        assert adapter.query_load_result(tid).test(0)
        assert adapter.query_load_result(tid) is None
    finally:
        adapter.close()


def test_close_marks_clean_and_closes_eventfds(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, [_key(1)], [_obj(4096, 1)])
    fds = [
        adapter.get_store_event_fd(),
        adapter.get_lookup_and_lock_event_fd(),
        adapter.get_load_event_fd(),
    ]

    def marker() -> bytes:
        with open(paths[0], "rb") as f:
            f.seek(CLEAN_MARKER_OFF)
            return f.read(10)

    # The marker is cleared while the pool is open, so a crash rescans.
    assert marker() != b"KVLOGCLEAN"
    adapter.close()
    assert marker() == b"KVLOGCLEAN"
    for fd in fds:
        with pytest.raises(OSError):
            os.fstat(fd)
    adapter = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _lookup(adapter, [_key(1)]) == [True]
    finally:
        adapter.close()


def test_refused_constructor_closes_its_eventfds(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    fd = os.open(os.devnull, os.O_RDONLY)
    os.close(fd)
    with pytest.raises(ValueError, match="format_if_empty"):
        KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    # The three eventfds were released: the lowest free fd is the same.
    again = os.open(os.devnull, os.O_RDONLY)
    os.close(again)
    assert again == fd


def _marker(path: str) -> bytes:
    with open(path, "rb") as f:
        f.seek(CLEAN_MARKER_OFF)
        return f.read(10)


def test_dropping_a_closed_adapter_leaves_a_newer_pool_dirty(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    old = KvlogNativeL2Adapter(_config(paths))
    old.close()
    new = KvlogNativeL2Adapter(_config(paths, format_if_empty=False))
    try:
        assert _marker(paths[0]) != b"KVLOGCLEAN"
        del old
        gc.collect()
        # The open pool must stay dirty, or a crash now skips its resync.
        assert _marker(paths[0]) != b"KVLOGCLEAN"
    finally:
        new.close()


def test_dropping_an_unclosed_adapter_does_not_mark_clean(tmp_path):
    paths = _devices(tmp_path, 1, 2)
    adapter = KvlogNativeL2Adapter(_config(paths))
    _store(adapter, [_key(1)], [_obj(4096, 1)])
    del adapter
    gc.collect()
    # No close is a crash: the next open must rescan (README: Rust never
    # writes the marker on drop).
    assert _marker(paths[0]) != b"KVLOGCLEAN"


def test_reclaim_deletions_reach_listeners_without_a_call(tmp_path):
    # Reclaim runs in the engine's background thread; its "deleted" events
    # must be dispatched by the shell's event thread, not wait for the next
    # adapter call (as the Python reclaimer notified directly).
    # The watermarks keep the background reclaimer idle while the stores run:
    # a store's own drain could otherwise dispatch the deletes first.
    cfg = py._config(
        py._devices(tmp_path, 1, 4),
        reclaim_low_watermark=1e-9,
        reclaim_high_watermark=2e-9,
        placement="hash",
    )
    adapter = KvlogNativeL2Adapter(cfg)
    threads: set[str] = set()
    got = threading.Event()

    class Rec(py._Recorder):
        def on_l2_keys_deleted(self, keys):
            threads.add(threading.current_thread().name)
            got.set()

    adapter.register_listener(Rec())
    try:
        size = 7 << 20  # four objects fill a 32 MiB segment
        for c in range(0, 6, 2):
            py._store(adapter, [py._key(c), py._key(c + 1)], [py._obj(size, 0)] * 2)
        # One engine reclaim pass, as the background thread runs it; no
        # adapter call follows, so only the event thread can dispatch.
        assert adapter._engine._reclaim_once(0.9, 0.95)
        assert got.wait(10)
        assert threads == {"kvlog-events"}
    finally:
        adapter.close()


def test_split_object_round_trips_through_the_shell(tmp_path):
    # A 32 MiB tp1 object on 4 devices is 4 pieces inside the engine; the
    # shell still sees one key, one buffer and the object's size.
    adapter = KvlogNativeL2Adapter(py._config(py._devices(tmp_path, 4, 4)))
    try:
        size = (32 << 20) + 4097
        py._store(adapter, [py._key(1)], [py._obj(size, 5)])
        assert py._lookup(adapter, [py._key(1)]) == [True]
        out = py._obj(size, 0)
        assert py._load(adapter, [py._key(1)], [out]) == [True]
        assert torch.equal(out.raw_data, py._obj(size, 5).raw_data)
        assert adapter.get_usage().total_bytes_used == size
        assert [e.size_bytes for e in adapter.list_l2_keys().entries] == [size]
    finally:
        adapter.close()


def test_listener_may_close_the_adapter_from_the_event_thread(tmp_path):
    # Review r1 F22: close() from a background "deleted" notification runs
    # on the event thread, which cannot join itself; it must still close
    # the engine (clean marker) and the eventfds.
    paths = py._devices(tmp_path, 1, 4)
    cfg = py._config(
        paths, reclaim_low_watermark=0.3, reclaim_high_watermark=0.6, placement="hash"
    )
    adapter = KvlogNativeL2Adapter(cfg)
    got, stored, closed = threading.Event(), threading.Event(), threading.Event()
    errors: list[BaseException] = []

    class Closer(py._Recorder):
        def on_l2_keys_deleted(self, keys):
            got.set()
            stored.wait(10)  # the test's stores are done with the adapter
            try:
                adapter.close()
            except BaseException as e:  # noqa: BLE001
                errors.append(e)
            closed.set()

    adapter.register_listener(Closer())
    size = 7 << 20  # four objects fill a 32 MiB segment
    for c in range(0, 16, 2):
        if got.is_set():
            break
        # Results straight from the engine: the blocked listener holds the
        # adapter's poll lock.
        objs = [py._obj(size, 0)] * 2  # alive until the result is popped
        tid = adapter.submit_store_task([py._key(c), py._key(c + 1)], objs)
        while not any(r[0] == tid for r in adapter._engine.pop_store_results()):
            time.sleep(0.01)
    stored.set()
    assert closed.wait(10)
    adapter._event_thread.join(10)
    assert not errors, errors
    assert not adapter._event_thread.is_alive()
    assert _marker(paths[0]) == b"KVLOGCLEAN"
    adapter.close()  # a second close returns at once


def _finishes(fn, timeout: float = 10) -> bool:
    """Run ``fn`` on a daemon thread; whether it returned within ``timeout``."""
    t = threading.Thread(target=fn, daemon=True)
    t.start()
    t.join(timeout)
    return not t.is_alive()


def _store_unannounced(adapter, keys) -> None:
    """Store ``keys`` and pop the result from the engine: the "stored"
    event stays queued for the next drain."""
    objs = [py._obj(4096, 0)] * len(keys)
    tid = adapter.submit_store_task(keys, objs)
    while not any(r[0] == tid for r in adapter._engine.pop_store_results()):
        time.sleep(0.01)


def test_listener_close_from_a_poll_does_not_deadlock(tmp_path):
    # Review r2 C-close (a): a listener closes from a drain on a caller's
    # thread (holding the poll lock) while the event thread waits for it.
    paths = py._devices(tmp_path, 1, 4)
    adapter = KvlogNativeL2Adapter(py._config(paths))

    class Closer(py._Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            adapter._event_efd.notify()
            time.sleep(0.3)  # the event thread now waits for the poll lock
            adapter.close()

    adapter.register_listener(Closer())
    assert _finishes(lambda: py._store(adapter, [py._key(1)], [py._obj(4096, 0)]))
    adapter._event_thread.join(10)
    assert not adapter._event_thread.is_alive()
    assert _marker(paths[0]) == b"KVLOGCLEAN"


def test_listener_close_during_an_outside_close_does_not_deadlock(tmp_path):
    # Review r2 C-close (b): a listener on the event thread closes while
    # another thread is inside close() waiting for the event thread.
    paths = py._devices(tmp_path, 1, 4)
    adapter = KvlogNativeL2Adapter(py._config(paths))
    entered, closing = threading.Event(), threading.Event()

    class Closer(py._Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            if threading.current_thread() is not adapter._event_thread:
                return
            entered.set()
            closing.wait(10)
            time.sleep(0.3)  # the outside close() is now waiting
            adapter.close()

    adapter.register_listener(Closer())
    _store_unannounced(adapter, [py._key(1)])
    adapter._event_efd.notify()  # the event thread drains the event
    assert entered.wait(10)

    def outside():
        closing.set()
        adapter.close()

    assert _finishes(outside)
    assert not adapter._event_thread.is_alive()
    assert _marker(paths[0]) == b"KVLOGCLEAN"


def test_listener_close_during_the_final_drain_does_not_deadlock(tmp_path):
    # Review r2 C-close (c): the final drain of close() reaches a listener
    # that calls close() again.
    paths = py._devices(tmp_path, 1, 4)
    adapter = KvlogNativeL2Adapter(py._config(paths))
    heard = threading.Event()

    class Closer(py._Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            heard.set()
            adapter.close()

    adapter.register_listener(Closer())
    _store_unannounced(adapter, [py._key(1)])
    assert _finishes(adapter.close)
    assert heard.is_set()
    assert not adapter._event_thread.is_alive()
    assert _marker(paths[0]) == b"KVLOGCLEAN"


def test_adapter_works_with_event_fds_above_1024(tmp_path):
    # Review r3 (Codex 1): select() rejects an fd >= 1024 with ValueError,
    # which closed a freshly opened adapter; the loop must use poll().
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard < 1200:
        pytest.skip(f"RLIMIT_NOFILE hard limit {hard} is below 1200")
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, 1200), hard))
    filler: list[int] = []
    adapter = None
    try:
        while not filler or filler[-1] < 1030:
            filler.append(os.open(os.devnull, os.O_RDONLY))
        adapter = KvlogNativeL2Adapter(py._config(py._devices(tmp_path, 1, 4)))
        assert adapter._event_efd.fileno() >= 1024
        time.sleep(0.2)
        assert adapter._event_thread.is_alive()
        assert not adapter.wait_closed(0)
        on_thread = threading.Event()

        class Rec(py._Recorder):
            def on_l2_keys_stored(self, keys, sizes):
                if threading.current_thread() is adapter._event_thread:
                    on_thread.set()

        adapter.register_listener(Rec())
        py._store(adapter, [py._key(1)], [py._obj(4096, 1)])
        assert py._lookup(adapter, [py._key(1)]) == [True]
        # An event the event thread must dispatch on its own.
        _store_unannounced(adapter, [py._key(2)])
        adapter._event_efd.notify()
        assert on_thread.wait(10)
    finally:
        if adapter is not None:
            adapter.close()
        for fd in filler:
            os.close(fd)
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


def test_one_bad_event_does_not_lose_the_rest_of_the_batch(tmp_path, monkeypatch):
    # Review r3 (Codex 2): a key that fails to decode must not drop the
    # events after it in the same drain.
    # First Party
    from lmcache_l2_plugins.kvlog import native_adapter

    adapter = KvlogNativeL2Adapter(py._config(py._devices(tmp_path, 1, 4)))
    rec = py._Recorder()
    adapter.register_listener(rec)
    try:
        py._store(adapter, [py._key(1), py._key(2)], [py._obj(4096, 1)] * 2)
        real, calls = native_adapter._decode, []

        def decode(keys):
            calls.append(keys)
            if len(calls) == 1:
                raise ValueError("unsupported key version")
            return real(keys)

        monkeypatch.setattr(native_adapter, "_decode", decode)
        with adapter._poll_lock:  # both "deleted" events land in one drain
            adapter._engine.delete(native_adapter._encode([py._key(1)]))
            adapter._engine.delete(native_adapter._encode([py._key(2)]))
            adapter._drain_events()
        assert len(calls) == 2
        assert rec.deleted == [py._key(2)]
    finally:
        adapter.close()


def test_close_finishes_when_the_final_drain_raises(tmp_path):
    # Review r3 (Codex 2): an exception in the final drain left close()
    # waiting forever and the fds open.
    paths = py._devices(tmp_path, 1, 4)
    adapter = KvlogNativeL2Adapter(py._config(paths))
    fds = [
        adapter.get_store_event_fd(),
        adapter.get_lookup_and_lock_event_fd(),
        adapter.get_load_event_fd(),
        adapter._event_efd.fileno(),
    ]

    def boom():
        raise RuntimeError("final drain failed")

    adapter._drain_events = boom
    assert _finishes(adapter.close)
    assert adapter._closed.is_set()
    assert not adapter._event_thread.is_alive()
    assert _marker(paths[0]) == b"KVLOGCLEAN"
    for fd in fds:
        with pytest.raises(OSError):
            os.fstat(fd)


def test_failed_engine_close_leaves_the_event_fds_open(tmp_path):
    # Review r4 (L1): after a failed engine close, engine threads may still
    # signal the event fds; closing them would let a reused number be hit.
    paths = py._devices(tmp_path, 1, 4)
    adapter = KvlogNativeL2Adapter(py._config(paths))
    fds = [
        adapter.get_store_event_fd(),
        adapter.get_lookup_and_lock_event_fd(),
        adapter.get_load_event_fd(),
        adapter._event_efd.fileno(),
    ]
    real = adapter._engine

    class FailingClose:
        def __getattr__(self, name):
            return getattr(real, name)

        def close(self):
            real.close()
            raise RuntimeError("engine close failed")

    adapter._engine = FailingClose()
    assert _finishes(adapter.close)
    assert adapter._closed.is_set()
    for fd in fds:
        os.fstat(fd)  # still open
    adapter._close_efds()


def test_wait_closed_returns_after_a_listener_close(tmp_path):
    # Review r3 (Codex 3): a listener's close() returns before the engine
    # stops; wait_closed() is how its caller knows the pool is free.
    paths = py._devices(tmp_path, 1, 4)
    adapter = KvlogNativeL2Adapter(py._config(paths))
    returned = threading.Event()

    class Closer(py._Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            if threading.current_thread() is adapter._event_thread:
                adapter.close()
                returned.set()

    adapter.register_listener(Closer())
    assert not adapter.wait_closed(0)
    _store_unannounced(adapter, [py._key(1)])
    adapter._event_efd.notify()
    assert returned.wait(10)
    assert adapter.wait_closed(10)
    assert not adapter._event_thread.is_alive()
    assert _marker(paths[0]) == b"KVLOGCLEAN"


@pytest.mark.parametrize("ttl", [float("nan"), 0, -1.0])
def test_chain_hint_ttl_must_be_positive(tmp_path, ttl):
    # Review f5: NaN passed the old `ttl <= 0` check.
    with pytest.raises(ValueError, match="chain_hint_ttl_sec"):
        _config(_devices(tmp_path, 1, 2), chain_hint_ttl_sec=ttl)


def test_infinite_chain_hint_ttl_is_accepted(tmp_path):
    adapter = KvlogNativeL2Adapter(
        _config(_devices(tmp_path, 1, 2), chain_hint_ttl_sec=float("inf"))
    )
    adapter.close()
