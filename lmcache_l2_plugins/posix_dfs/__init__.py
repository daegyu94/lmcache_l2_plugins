# SPDX-License-Identifier: Apache-2.0
"""LMCache L2 adapter plugin: a shared namespace on a POSIX distributed FS."""

# First Party
from lmcache_l2_plugins.posix_dfs.adapter import (
    PosixDfsL2Adapter,
    PosixDfsL2AdapterConfig,
)

__all__ = ["PosixDfsL2Adapter", "PosixDfsL2AdapterConfig"]
