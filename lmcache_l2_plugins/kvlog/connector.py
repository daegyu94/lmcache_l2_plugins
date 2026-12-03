# SPDX-License-Identifier: Apache-2.0
"""Thin Python shell over the Rust kvlog connector.

The L2AdapterInterface and the placement policy stay in Python; this module
is the boundary to ``kvlog_native``. Build the extension with
``maturin develop --release`` in ``rust/kvlog_native``.
"""

# Future
from __future__ import annotations

try:
    # Third Party
    from kvlog_native import NativePool as _NativePool
except ImportError as _e:  # pragma: no cover - exercised on machines without Rust
    _NativePool = None
    _IMPORT_ERROR = _e


class KvlogNativePool:
    """Python-side connector for one Rust segment-log pool."""

    def __init__(
        self,
        directory: str,
        pool_name: str,
        segment_bytes: int,
        segments: int,
        align: int,
        *,
        format_if_empty: bool = False,
        use_odirect: bool = False,
    ) -> None:
        if _NativePool is None:  # pragma: no cover
            raise ImportError(
                "kvlog_native is not built; run `maturin develop --release` "
                "in rust/kvlog_native"
            ) from _IMPORT_ERROR
        self._pool = _NativePool(
            directory,
            pool_name,
            segment_bytes,
            segments,
            align,
            format_if_empty,
            use_odirect,
        )

    def scan(self):
        return self._pool.scan()

    def allocate(self, span: int, deletes: int = 0):
        return self._pool.allocate(span, deletes)

    def write_object(
        self,
        seg: int,
        off: int,
        epoch: int,
        seq: int,
        ident: bytes,
        gang: int,
        storage_key: bytes,
        payload,
    ) -> None:
        self._pool.write_object(
            seg, off, epoch, seq, ident, gang, storage_key, bytes(payload)
        )

    def write_tombstones(self, seg, off, epoch, items) -> None:
        self._pool.write_tombstones(seg, off, epoch, items)

    def read_object(self, seg: int, off: int, length: int) -> bytes:
        return bytes(self._pool.read_object(seg, off, length))

    def release(self, seg: int) -> None:
        self._pool.release(seg)

    def flush(self) -> None:
        self._pool.flush()

    def stats(self) -> dict:
        return dict(self._pool.stats())
