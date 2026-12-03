# SPDX-License-Identifier: Apache-2.0
"""Remove each test's sparse pools when it ends, passed or failed.

pytest keeps ``tmp_path`` directories after the session; kvlog pools are
sparse but their pages stay cached, and TMPDIR may be a tmpfs.
"""

# Standard
import shutil

# Third Party
import pytest


@pytest.fixture
def tmp_path(tmp_path):
    yield tmp_path
    shutil.rmtree(tmp_path, ignore_errors=True)
