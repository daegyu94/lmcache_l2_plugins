# SPDX-License-Identifier: Apache-2.0
"""Shared POSIX filesystem storage for LMCache MP."""

# Standard
from typing import Any

__all__ = [
    "ManifestFsL2Adapter",
    "ManifestFsL2AdapterConfig",
    "ManifestFsNativeL2Adapter",
    "ManifestFsNativeL2AdapterConfig",
]


def __getattr__(name: str) -> Any:
    """Load an adapter on demand, so importing the package needs neither."""
    if name in {"ManifestFsL2Adapter", "ManifestFsL2AdapterConfig"}:
        # First Party
        from lmcache_l2_plugins.manifest_fs import adapter

        return getattr(adapter, name)
    if name in {"ManifestFsNativeL2Adapter", "ManifestFsNativeL2AdapterConfig"}:
        # First Party
        from lmcache_l2_plugins.manifest_fs import connector

        return getattr(connector, name)
    raise AttributeError(name)
