# SPDX-License-Identifier: Apache-2.0
"""Shared fixtures for the posix_dfs tests."""

# Standard
from collections.abc import Iterator
import os
import shutil
import sys
import tempfile

# Third Party
import pytest

# The package check runs pytest with -I and --import-mode=importlib, which
# leave this directory off sys.path; the tests import the helpers by name.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Third Party
from posix_dfs_helpers import FakeClock  # noqa: E402


@pytest.fixture
def root(tmp_path) -> Iterator[str]:
    """A fresh namespace directory, on tmpfs when the host has one."""
    base = "/dev/shm" if os.access("/dev/shm", os.W_OK) else str(tmp_path)
    path = tempfile.mkdtemp(prefix="posix_dfs_test_", dir=base)
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()
