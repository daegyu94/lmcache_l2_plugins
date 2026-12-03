# SPDX-License-Identifier: Apache-2.0
"""Native connector tests; skipped unless kvlog_native is built."""

# Third Party
import pytest

pytest.importorskip("kvlog_native")

# First Party
from lmcache_l2_plugins.kvlog.connector import KvlogNativePool


def test_native_pool_roundtrip(tmp_path):
    pool = KvlogNativePool(
        str(tmp_path), "p", 1 << 20, 4, 4096, format_if_empty=True
    )
    ident = b"\x07" * 16
    payload = b"\x09" * 100
    seg, off, epoch = pool.allocate(8192)
    pool.write_object(seg, off, epoch, 1, ident, 42, b"key", payload)
    records = pool.scan()
    assert any(
        r[0] == seg
        and bytes(r[3]) == ident
        and r[5] == 100
        and bytes(r[7]) == b"key"
        for r in records
    )
    assert pool.read_object(seg, off, 100) == payload
    pool.release(seg)
    assert pool.scan() == []
    pool.flush()
