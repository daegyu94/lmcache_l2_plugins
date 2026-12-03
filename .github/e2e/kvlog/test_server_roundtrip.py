# SPDX-License-Identifier: Apache-2.0
"""kvlog-specific inputs for the shared LMCache server round-trip case."""

# Future
from __future__ import annotations

# Standard
from typing import TYPE_CHECKING
import os

# Third Party
from e2e.common_scripts.cases import L2Backend, assert_store_clear_retrieve
import pytest

if TYPE_CHECKING:
    # Third Party
    from lmcache.v1.distributed.api import ObjectKey

SEGMENT_BYTES = 32 << 20


def _scan_identities(paths: list[str]) -> set[bytes]:
    """Read every object header straight from the device files."""
    # First Party
    from lmcache_l2_plugins.kvlog.format import (
        DATA_START,
        OBJECT_HEADER_BYTES,
        SEGMENT_HEADER_BYTES,
        SUPERBLOCK_BYTES,
        ObjectHeader,
        Superblock,
        decode_segment_header,
        record_span,
    )

    found: set[bytes] = set()
    for path in paths:
        with open(path, "rb") as f:
            sb = Superblock.decode(f.read(SUPERBLOCK_BYTES))
            if sb is None:
                continue
            for seg in range(sb.num_segments):
                base = DATA_START + seg * sb.segment_bytes
                f.seek(base)
                epoch = decode_segment_header(
                    f.read(SEGMENT_HEADER_BYTES), sb.device_uuid, seg
                )
                if epoch is None:
                    continue
                off = SEGMENT_HEADER_BYTES
                while off + OBJECT_HEADER_BYTES <= sb.segment_bytes:
                    f.seek(base + off)
                    header = ObjectHeader.decode(f.read(OBJECT_HEADER_BYTES))
                    if header is None or header.epoch != epoch:
                        break
                    if not header.is_delete:
                        found.add(header.ident)
                    off += record_span(header, sb.align)
    return found


@pytest.fixture
def l2_backend() -> L2Backend:
    """Configure kvlog on file devices and an on-disk existence probe."""
    devices = os.environ.get("KVLOG_DEVICES")
    if not devices:
        pytest.skip("Set KVLOG_DEVICES; see docs/source/developer_guide/e2e/kvlog.md")
    paths = devices.split(",")

    # Third Party
    from lmcache.v1.distributed.key_codec import encode_storage_key

    # First Party
    from lmcache_l2_plugins.kvlog.format import identity_hash

    def exists(keys: list[ObjectKey]) -> list[bool]:
        on_disk = _scan_identities(paths)
        return [identity_hash(encode_storage_key(k).encode()) in on_disk for k in keys]

    return L2Backend(
        adapter_config={
            "type": "plugin",
            "module_path": "lmcache_l2_plugins.kvlog.adapter",
            "class_name": "KvlogL2Adapter",
            "adapter_params": {
                "pool_name": "e2e",
                "devices": paths,
                "format_if_empty": True,
                "segment_bytes": SEGMENT_BYTES,
                "use_odirect": False,
            },
        },
        status_type="kvlog",
        exists=exists,
    )


def test_server_roundtrip(
    l2_backend: L2Backend, lmcache_server: tuple[str, str]
) -> None:
    """Run the shared store/clear/retrieve case against kvlog file devices."""
    assert_store_clear_retrieve(l2_backend, lmcache_server)
