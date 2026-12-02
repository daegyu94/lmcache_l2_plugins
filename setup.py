# SPDX-License-Identifier: Apache-2.0
"""Derive extras from plugin declarations without importing plugin code."""

# Standard
from pathlib import Path
import runpy
import sys

# Third Party
from setuptools import setup
from setuptools_rust import Binding, RustExtension

# setuptools executes setup.py without guaranteeing the source root is on
# sys.path. Load only the build helper, never the runtime plugin package.
root = Path(__file__).resolve().parent
declarations = runpy.run_path(str(root / "build_support/plugins.py"))
extras = declarations["optional_dependencies"](root)
native = sys.platform == "linux" and "manifest_fs" in extras
setup(
    extras_require=extras,
    rust_extensions=[
        RustExtension(
            "lmcache_l2_plugins.manifest_fs._native",
            path="rust/manifest_fs/Cargo.toml",
            binding=Binding.PyO3,
            args=["--locked"],
            # Without Rust, the Python manifest_fs adapter still installs.
            optional=True,
        )
    ]
    if native
    else [],
    options={"bdist_wheel": {"py_limited_api": "cp311"}} if native else {},
)
