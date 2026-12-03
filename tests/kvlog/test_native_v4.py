# SPDX-License-Identifier: Apache-2.0
"""Golden test: the Rust v4 device reads a pool written by the Python engine.

The Python engine is the oracle. A pool is written and deleted through the
Python adapter, then the same file is scanned by ``kvlog_native`` and the
winner per identity (highest seq, tombstone wins) must match the Python
index, including segment, offset, length and storage key.
"""

# Standard
from importlib import util
from pathlib import Path

# Third Party
from lmcache.v1.distributed.key_codec import encode_storage_key
import pytest

# First Party
from lmcache_l2_plugins.kvlog import KvlogL2Adapter

native = pytest.importorskip("kvlog_native")

_spec = util.spec_from_file_location(
    "kvlog_test_helpers", Path(__file__).with_name("test_kvlog_adapter.py")
)
helpers = util.module_from_spec(_spec)
_spec.loader.exec_module(helpers)


def test_rust_v4_reads_python_pool(tmp_path):
    paths = helpers._devices(tmp_path, 1, 4)
    adapter = KvlogL2Adapter(helpers._config(paths))
    keys = [helpers._key(1), helpers._key(2)]
    payloads = [helpers._obj(1 << 20, 1), helpers._obj(1 << 20, 2)]
    helpers._store(adapter, keys, payloads)
    adapter.delete([keys[0]])
    entries = {
        ident: (entry.seq, entry.length, entry.dev, entry.seg, entry.off)
        for ident, entry in adapter._index.items()
    }
    adapter.close()

    rust = native.NativeV4Device(
        paths[0], "test", helpers.SEG, 0, 16384, False, False
    )
    records = rust.scan()
    best = {}
    for seg, epoch, is_delete, ident, seq, length, off, key in records:
        ident = bytes(ident)
        prev = best.get(ident)
        if prev is None or prev[0] < seq:
            best[ident] = (seq, is_delete, seg, epoch, length, off, bytes(key))
    live = {i: v for i, v in best.items() if not v[1]}

    for ident, (seq, length, _dev, seg, off) in entries.items():
        assert ident in live
        rseq, rdel, rseg, _epoch, rlen, roff, _key = live[ident]
        assert not rdel
        assert (rseq, rlen, rseg, roff) == (seq, length, seg, off)

    deleted = helpers._ident(keys[0])
    assert deleted in best and best[deleted][1]
    survivor = helpers._ident(keys[1])
    assert survivor not in best or not best[survivor][1]
    v = live[survivor]
    assert v[6] == encode_storage_key(keys[1]).encode()
    data = rust.read_object(v[2], v[5], v[4])
    assert data == bytes(payloads[1].raw_data.numpy().tobytes())
    rust.mark_clean()
