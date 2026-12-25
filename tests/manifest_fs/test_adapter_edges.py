# SPDX-License-Identifier: Apache-2.0
"""Adapter and on-disk format edges: what LMCache hears, keys and options no
other test covers."""

# Standard
import gc
import random
import threading
import time
import weakref

# Third Party
from engines import native_threads, pool_mod
from lmcache.v1.distributed.api import ObjectKey
from lmcache.v1.distributed.key_codec import decode_storage_key
from test_manifest_fs_adapter import (
    Arena,
    Recorder,
    key,
    list_all,
    load,
    lookup,
    make_adapter,
    store,
    wait_fd,
)
import pytest

# First Party
from lmcache_l2_plugins.manifest_fs import ManifestFsL2AdapterConfig, native

n = native.module()
OBJ = (4, 256)


@pytest.mark.parametrize("background", [False, True])
def test_a_superseded_pool_is_not_healthy(root, monkeypatch, background):
    """A pool that found a later owner never stores again: say so."""
    monkeypatch.setattr(pool_mod, "LOG_MIN_BLOCKS", 1)
    monkeypatch.setattr(
        pool_mod, "BACKGROUND_ROTATE_KEYS", 0 if background else 1 << 40
    )
    arena = Arena()
    a = make_adapter(root, arena.desc())
    with monkeypatch.context() as m:
        m.setattr(pool_mod, "_owned", set())
        b = make_adapter(root, arena.desc())
    try:
        for i in range(400):
            ok = store(a, [key(i)], [arena.obj(OBJ)])
            arena.reset()
            if a._pool._superseded:
                break
        assert a._pool._superseded
        assert not store(a, [key(1000)], [arena.obj(OBJ)])
        st = a.report_status()
        print("log_error", st["log_error"], "ok", ok)
        assert not st["is_healthy"]
    finally:
        a.close()
        b.close()


def test_a_batch_that_names_a_key_twice_succeeds(root):
    arena = Arena()
    a = make_adapter(root, arena.desc())
    try:
        o = arena.obj(OBJ, fill=1.0)
        ok = store(a, [key(1), key(1)], [o, o])
        assert lookup(a, [key(1)]) == [True]
        assert ok
    finally:
        a.close()


def test_a_listener_registered_during_a_delete_hears_the_delete_last(root):
    """LMCache adds the adapter to its store controller before it registers
    the eviction listener, so changes run while the replay is taken."""
    arena = Arena()
    a = make_adapter(root, arena.desc())
    a.set_backend_identity("plugin")
    assert store(a, [key(1)], [arena.obj(OBJ)])
    order = []
    t = threading.Thread(target=a.delete, args=([key(1)],))

    class L(Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            t.start()
            t.join(0.5)  # it waits to report until the replay is over
            order.append("stored")

        def on_l2_keys_deleted(self, keys):
            order.append("deleted")

    try:
        a.register_listener(L())
        t.join(10)
        assert list_all(a) == []
        assert order[-1] == "deleted", order
    finally:
        a.close()


def test_a_listener_registered_during_a_store_hears_it_once(root, monkeypatch):
    arena = Arena()
    a = make_adapter(root, arena.desc())
    a.set_backend_identity("plugin")
    published, go = threading.Event(), threading.Event()

    def hook(point):
        if point == "store.after_put":
            published.set()
            assert go.wait(10)

    monkeypatch.setattr(pool_mod, "fault_hook", hook)
    rec = Recorder()
    try:
        a.submit_store_task([key(1)], [arena.obj(OBJ)])
        assert published.wait(10)
        a.register_listener(rec)
        go.set()
        wait_fd(a.get_store_event_fd())
        assert [k for k, _ in rec.stored] == [key(1)]
    finally:
        go.set()
        a.close()


@pytest.mark.parametrize("ms", [10**17, 10**20, 10**24])
def test_a_huge_refresh_is_refused_or_works(root, ms):
    before = set(native_threads(lambda t: t == "manifest-fs-refresh"))
    try:
        a = make_adapter(root, refresh_ms=ms)
    except ValueError:
        return
    try:
        time.sleep(0.5)
        new = set(native_threads(lambda t: t == "manifest-fs-refresh")) - before
        assert new and all(t.is_alive() for t in new), "refresh thread died"
    finally:
        a.close()


@pytest.mark.parametrize(
    "f",
    [{"capacity_gb": 10**400}, {"max_task_age_s": 10**400}, {"refresh_ms": 10**400}],
)
def test_huge_integers_are_value_errors(f):
    with pytest.raises(ValueError):
        ManifestFsL2AdapterConfig.from_dict(
            {"root": "/x", "pool_id": "a", "capacity_gb": 1, **f}
        )


def test_keys_round_trip_and_never_collide():
    rng = random.Random(3)
    parts = ["", "a", "0", "x1-e30", "00000000", "é/ü", "a b", "-SEP-", "m\n", "0" * 64]
    seen: dict = {}
    for _ in range(40000):
        k = ObjectKey(
            chunk_hash=rng.randbytes(rng.choice([1, 4, 32]))
            if rng.random() < 0.5
            else b"\0" * rng.choice([1, 4, 32]),
            model_name=rng.choice(parts),
            kv_rank=rng.choice([0, 1, 255, 2**32 - 1, 2**40]),
            object_group_id=rng.choice([0, 1, 16, 255]),
            cache_salt=rng.choice(["", "a", "0", "x1-e30", "é"]),
            tags=rng.choice(
                [{}, {"a": "b"}, {"a": "@"}, {"@": ""}, {"a": "b", "c": "d"}]
            ),
        )
        from lmcache.v1.distributed.key_codec import encode_storage_key

        s = encode_storage_key(k)
        assert decode_storage_key(s) == k
        for tag in ("", "0", "00000000", "a", "x1-e30"):
            full = ("@%s@" % tag if tag else "") + s
            assert seen.setdefault(full, (tag, k)) == (tag, k), full


@pytest.mark.parametrize("reuse", [False, True])
def test_usage_follows_the_pool_under_churn(root, reuse):
    """Stores, layout replacements, deletes and drops from three threads."""
    arena = Arena(64 << 20)
    a = make_adapter(root, arena.desc(), object_reuse=reuse, refresh_ms=5)
    a.set_backend_identity("plugin")
    state: dict = {}
    bad = []

    class L(Recorder):
        def on_l2_keys_stored(self, keys, sizes):
            for k in keys:
                if k in state:
                    bad.append(("twice", k))
                state[k] = 1

        def on_l2_keys_deleted(self, keys):
            for k in keys:
                if state.pop(k, None) is None:
                    bad.append(("unknown", k))

    a.register_listener(L())
    shapes = [(4, 1024), (3, 5000), (2, 32, 128, 8), (2, 64, 64, 8)]
    objs = [[arena.obj(s) for s in shapes] for _ in range(8)]
    stop = time.monotonic() + 6

    def run(t):
        rng = random.Random(t)
        while time.monotonic() < stop:
            ks = rng.sample(range(120), 8)
            if rng.random() < 0.15:
                a.delete([key(i) for i in ks[:3]])
            else:
                a.submit_store_task(
                    [key(i) for i in ks], [rng.choice(objs[j]) for j in range(8)]
                )
                while a._engine.running() > 6:
                    time.sleep(0.001)

    ts = [threading.Thread(target=run, args=(t,)) for t in range(3)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    while a._engine.running():
        time.sleep(0.01)
    try:
        st = a.report_status()
        assert st["dropped_segments"] + st["reused_slots"] > 5, st
        assert not bad, bad[:5]
        listed = list_all(a)
        assert len({e.key.chunk_hash_hex for e in listed}) == len(listed) == len(state)
        assert a.get_usage().total_bytes_used == sum(e.size_bytes for e in listed)
        assert sum(a.get_usage().bytes_by_cache_salt.values()) == sum(
            e.size_bytes for e in listed
        )
    finally:
        a.close()


def test_the_decoders_never_panic():
    rng = random.Random(11)
    e = ((3, 77, 4), 8192, 5000, 42, 1, bytes(16))
    recs = [
        n.encode_put(n.key_hash("m@0@0@00"), e, "m@0@0@00"),
        n.encode_del(bytes(16), e),
        n.encode_drop((3, 77, 4)),
    ]
    seen = set()
    for i in range(150000):
        rr = [bytearray(rng.choice(recs)) for _ in range(rng.randrange(1, 60))]
        for _ in range(rng.randrange(3)):
            r = rng.choice(rr)
            r[rng.randrange(len(r))] = rng.choice([0, 1, 2, 3, 127, 255])
        body = bytearray(
            b"DFSL" + (3).to_bytes(4, "little") + (77).to_bytes(8, "little")
        )
        body += (0).to_bytes(8, "little")
        body += rng.choice([len(rr), 0, 65535, len(rr) + 1]).to_bytes(2, "little")
        for r in rr:
            body += r
        body = body[:4092]
        if rng.random() < 0.3:  # records up to the last byte
            body += bytes([rng.choice([1, 2, 3])]) * (4092 - len(body))
        try:
            out = n.parse_block(n.seal(bytes(body)), 3, 77, 0, rng.random() < 0.5)
            seen.add("none" if out is None else "ok")
            for r in out or ():
                if r[0] == 1:
                    s, off, length = r[2][:3]
                    assert length and off % 4096 == 0 and off + length < 1 << 63
        except ValueError:
            seen.add("err")
        if i % 10 == 0:
            sb = bytearray(rng.randbytes(96))
            sb[:12] = b"DFSPSUP3" + rng.choice([1, 2, 2, 3]).to_bytes(4, "little")
            try:
                n.super_decode(n.seal(bytes(sb)))
            except (ValueError, RuntimeError):
                pass
    assert seen == {"ok", "err"}
    for size in (0, 1, 26, 4095, 4097):
        assert n.super_decode(bytes(size)) is None
        assert n.parse_block(bytes(size), 3, 77, 0) is None


def test_the_readme_table_has_the_defaults():
    import inspect
    import os
    import re

    path = os.path.join(os.path.dirname(native.__file__), "README.md")
    rows = dict(re.findall(r"^\| `(\w+)` \| ([^|]+) \|", open(path).read(), re.M))
    sig = inspect.signature(ManifestFsL2AdapterConfig.__init__).parameters
    cfg = ManifestFsL2AdapterConfig.from_dict(
        {"root": "/x", "pool_id": "a", "capacity_gb": 1}
    )
    for name, p in sig.items():
        if name == "self":
            continue
        want = rows[name].strip().strip('"')
        if p.default is inspect.Parameter.empty:
            assert want == "required"
        else:
            assert str(p.default).lower().removesuffix(".0") == want, name
            assert getattr(cfg, name) == p.default, name
        assert "- %s (" % name in cfg.help(), name


def _old_pool(root, skeys):
    """A pool ``a`` holding ``skeys``, as an earlier server left it."""
    pool = native.OwnerPool(root, "a", capacity_bytes=6 << 20, streams=4)
    assert pool.store(
        [(native.key_hash(s), s, memoryview(bytearray(5000)), 7) for s in skeys]
    )[1]
    pool.close()


def test_a_key_this_lmcache_cannot_decode_does_not_stop_the_start(root):
    """A pool outlives the LMCache version that filled it. v0.5.7 (supported,
    README) decodes no tagged (six-field) key that later versions write; here
    a tags token of a later version stands for it."""
    good = "org/model@00000000@0@00000001"
    _old_pool(root, [good, good + "@@x2-abcd"])
    a = make_adapter(root)
    try:
        a.set_backend_identity("plugin")  # raises: LMCache's server start fails
        assert a.get_usage().total_bytes_used == 8192
        assert len(list_all(a)) == 1
    finally:
        a.close()


def test_a_drop_reports_the_keys_beside_one_it_cannot_decode(root):
    good = "org/model@00000000@0@00000001"
    a = make_adapter(root)
    a.set_backend_identity("plugin")
    try:
        skeys = [good, good + "@@x2-abcd"]
        a._pool.store(
            [(native.key_hash(s), s, memoryview(bytearray(5000)), 7) for s in skeys]
        )
        assert a.get_usage().total_bytes_used == 8192
    finally:
        a.close()


def test_the_longest_key_survives_a_restart_and_a_longer_one_harms_nobody(root):
    pool = native.OwnerPool(root, "a", capacity_bytes=6 << 20, streams=4)
    buf = memoryview(bytearray(5000))

    def it(s):
        return (native.key_hash(s), s, buf, 7)

    longest = "m" * n.MAX_KEY_BYTES
    assert pool.store([it(longest)])[1]
    with pytest.raises(ValueError, match="longer than"):
        pool.store([it("m" * (n.MAX_KEY_BYTES + 1))])
    assert pool.store([it("next")])[1]
    pool.close()
    pool = native.OwnerPool(root, "a", capacity_bytes=6 << 20, streams=4)
    assert {s for _, s, _ in pool.live()} == {longest, "next"}
    pool.close()


def test_a_block_of_another_start_ends_the_log():
    rec = n.encode_drop((3, 77, 4))
    block = n.pack_blocks([rec], 3, 77, 0)
    assert n.parse_block(block, 3, 77, 0)
    assert n.parse_block(block, 3, 78, 0) is None


def test_own_only_load_never_reads_a_peer_that_has_the_key(root, io_plan):
    """test_own_only_load_of_a_key_deleted_before_it_runs_misses, once ``a``
    has indexed the peer's copy; without that wait it passes with the
    ``own_only`` guard of ``load_one`` removed."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), refresh_ms=20, num_workers=1)
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=20)
    hang = None
    try:
        k = [key(1)]
        assert store(b, k, [arena.obj(OBJ)]) and store(a, k, [arena.obj(OBJ)])
        assert store(a, [key(2)], [arena.obj(OBJ)])
        kh = native.key_hash(a._encode(key(1)))
        end = time.monotonic() + 10
        while not a._peers.lookup(kh):
            assert time.monotonic() < end
            time.sleep(0.01)
        hang = io_plan.block("pread", "/pools/a/seg.")
        a.submit_load_task([key(2)], [arena.obj(OBJ)])
        assert hang.entered.wait(10)
        tid = a.submit_load_task(k, [arena.obj(OBJ)])
        a.delete(k)
        hang.release.set()
        while (bits := a.query_load_result(tid)) is None:
            assert time.monotonic() < end
            time.sleep(0.01)
        assert not bits.test(0)
        assert not [
            c for c in io_plan.calls if c[0] == "pread" and "/pools/b/seg." in c[1]
        ]
    finally:
        if hang is not None:
            hang.release.set()
        a.close()
        b.close()


@pytest.mark.parametrize(
    "f",
    [
        {"object_reuse": "false"},  # truthy: it would turn the option on
        {"sync_log": 0},
        {"load_priority": "no"},
        {"miss_refresh_ms": -1},
        {"miss_refresh_ms": True},
        {"io_threads": 0},
        {"refresh_ms": 10**16},
    ],
)
def test_a_value_of_the_wrong_kind_is_refused(f):
    with pytest.raises(ValueError):
        ManifestFsL2AdapterConfig.from_dict(
            {"root": "/x", "pool_id": "a", "capacity_gb": 1, **f}
        )


def test_every_option_reaches_the_engine(root, monkeypatch):
    seen = {}

    def spy(cls):
        class Spy(cls):
            def __init__(self, *a, **kw):
                seen[cls.__name__] = kw
                super().__init__(*a, **kw)

        return Spy

    monkeypatch.setattr(native, "OwnerPool", spy(native.OwnerPool))
    monkeypatch.setattr(native, "PeerSet", spy(native.PeerSet))
    a = make_adapter(
        root,
        open_segments=3,
        io_threads=5,
        sync_log=False,
        load_priority=False,
        object_reuse=True,
        refresh_ms=70,
        miss_refresh_ms=9,
    )
    try:
        pool = seen["OwnerPool"]
        assert (pool["streams"], pool["write_threads"]) == (3, 5)
        assert (pool["sync_log"], pool["load_priority"]) == (False, False)
        assert (pool["object_reuse"], pool["peer_lag_s"]) == (True, 0.14)
        peers = seen["PeerSet"]
        assert (peers["max_reads"], peers["nudge_s"]) == (5, 0.009)
        assert peers["gate"] is a._pool.gate and peers["owner"] is a._pool
    finally:
        a.close()


def test_a_touched_object_outlives_untouched_ones(root):
    """L1 hits reach the pool only as ``submit_touch``. A short lag: with a long one
    this tiny pool is rewritten, so retired, whole within it."""
    arena = Arena(64 << 20)
    a = make_adapter(root, arena.desc(), object_reuse=True, refresh_ms=1)
    big = arena.obj((2, 64, 64, 8))
    try:
        i = 0
        while a.report_status()["reused_slots"] < 200:
            assert i < 20000
            a.submit_touch([key(0)])
            store(a, [key(i)], [big])
            i += 1
        assert lookup(a, [key(0), key(1)]) == [True, False]
    finally:
        a.close()


def test_a_task_that_ends_after_close_writes_to_no_reused_fd(root, io_plan, tmp_path):
    """Its event fd number may be another file's by then."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), num_workers=1)
    hang = io_plan.block("pwrite", "/pools/a/seg.")
    files = []
    try:
        a.submit_store_task([key(1)], [arena.obj(OBJ)])
        assert hang.entered.wait(10)
        with pytest.MonkeyPatch.context() as m:
            m.setattr("lmcache_l2_plugins.manifest_fs.adapter.CLOSE_WAIT_S", 0.1)
            with pytest.raises(RuntimeError):
                a.close()
        files = [open(tmp_path / str(i), "w+b", buffering=0) for i in range(32)]
        hang.release.set()
        end = time.monotonic() + 10
        while a._engine.running():
            assert time.monotonic() < end
            time.sleep(0.01)
        assert all(f.seek(0, 2) == 0 for f in files)
    finally:
        hang.release.set()
        for f in files:
            f.close()
        a.close()


def test_running_tasks_have_their_own_ids_and_keep_their_buffers(root, io_plan):
    arena = Arena()
    a = make_adapter(root, arena.desc(), num_workers=1)
    hang = io_plan.block("pwrite", "/pools/a/seg.")

    class Buf(bytearray):
        pass

    bufs = [Buf(4096), Buf(4096)]
    refs = [weakref.ref(b) for b in bufs]
    try:
        tids = [
            a._engine.submit_store([a._encode(key(i))], [b], [7])
            for i, b in enumerate(bufs)
        ]
        assert hang.entered.wait(10)
        assert len(set(tids)) == 2
        del bufs
        gc.collect()
        assert all(r() is not None for r in refs)
    finally:
        hang.release.set()
        a.close()


def test_only_own_objects_are_reported_as_accessed(root):
    """LMCache accounts an access to the pool that holds the object."""
    arena = Arena()
    a = make_adapter(root, arena.desc(), refresh_ms=20)
    b = make_adapter(root, arena.desc(), pool_id="b", refresh_ms=20)
    heard = []

    class L(Recorder):
        def on_l2_keys_accessed(self, keys):
            heard.extend(keys)

    a.set_backend_identity("plugin")
    a.register_listener(L())
    try:
        assert store(a, [key(1)], [arena.obj(OBJ)])
        assert store(b, [key(2)], [arena.obj(OBJ)])
        end = time.monotonic() + 10
        while not a._peers.lookup(native.key_hash(a._encode(key(2)))):
            assert time.monotonic() < end
            time.sleep(0.01)
        ks = [key(1), key(2)]
        assert load(a, ks, [arena.obj(OBJ), arena.obj(OBJ)]) == [True, True]
        assert set(heard) == {key(1)}
    finally:
        a.close()
        b.close()
