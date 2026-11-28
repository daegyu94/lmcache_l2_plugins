# SPDX-License-Identifier: Apache-2.0
"""posix_dfs inputs for the shared LMCache server round-trip case."""

# Future
from __future__ import annotations

# Standard
from typing import TYPE_CHECKING
import os
import uuid

# Third Party
from e2e.common_scripts.cases import L2Backend, assert_store_clear_retrieve
import pytest

if TYPE_CHECKING:
    # Third Party
    from lmcache.v1.distributed.api import ObjectKey


def _adapter_config(root: str, pool_id: str) -> dict[str, object]:
    return {
        "type": "plugin",
        "module_path": "lmcache_l2_plugins.posix_dfs",
        "class_name": "PosixDfsL2Adapter",
        "shared": True,
        "adapter_params": {
            "root": root,
            "pool_id": pool_id,
            "capacity_gb": 0.0625,
            "slab_mb": 16,
            "nfiles": 2,
            "grace_s": 2.0,
        },
    }


def _pool_keys(root: str, pool_id: str) -> set[bytes]:
    """Replay a pool's manifest from disk: the key hashes it holds now."""
    # First Party
    from lmcache_l2_plugins.posix_dfs import format as fmt

    pool_dir = os.path.join(root, "pools", pool_id)
    try:
        fd = os.open(os.path.join(pool_dir, "super"), os.O_RDONLY)
    except FileNotFoundError:
        return set()
    try:
        sb = fmt.read_super(fd)
    finally:
        os.close(fd)
    if sb is None or not sb.log_name:
        return set()
    fd = os.open(os.path.join(pool_dir, sb.log_name), os.O_RDONLY)
    try:
        recs, _, _ = fmt.read_log(fd, int(sb.log_name.split(".")[1]), 0, 1 << 20)
    finally:
        os.close(fd)
    live: dict[bytes, int] = {}
    for rec in recs:
        if isinstance(rec, fmt.PutRecord):
            live[rec.khash] = rec.entry.gen
        elif isinstance(rec, fmt.DelRecord) and live.get(rec.khash) == rec.gen:
            del live[rec.khash]
    return set(live)


def _backend(root: str, pool_id: str) -> L2Backend:
    # Third Party
    from lmcache.v1.distributed.key_codec import encode_storage_key

    # First Party
    from lmcache_l2_plugins.posix_dfs import format as fmt

    def exists(keys: list[ObjectKey]) -> list[bool]:
        held = _pool_keys(root, pool_id)
        return [fmt.key_hash(encode_storage_key(k)) in held for k in keys]

    return L2Backend(
        adapter_config=_adapter_config(root, pool_id),
        status_type="posix_dfs",
        exists=exists,
    )


@pytest.fixture
def posix_dfs_root() -> str:
    root = os.environ.get("POSIX_DFS_ROOT")
    if not root:
        pytest.skip(
            "Set POSIX_DFS_ROOT; see docs/source/developer_guide/e2e/posix_dfs.md"
        )
    path = os.path.join(root, uuid.uuid4().hex)
    os.makedirs(path)
    return path


@pytest.fixture
def l2_backend(posix_dfs_root: str) -> L2Backend:
    """One server's pool in a fresh namespace."""
    return _backend(posix_dfs_root, "server-a")


def test_server_roundtrip(
    l2_backend: L2Backend, lmcache_server: tuple[str, str]
) -> None:
    """Run the shared store/clear/retrieve case against a posix_dfs pool."""
    assert_store_clear_retrieve(l2_backend, lmcache_server)
