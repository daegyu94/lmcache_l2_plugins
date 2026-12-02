# SPDX-License-Identifier: Apache-2.0
"""Stable layout fingerprint for LMCache memory metadata."""

# Standard
from typing import Any
import hashlib

FORMAT_VERSION = 2


def fmt_fingerprint(metadata: Any) -> int:
    """Return the 64-bit fingerprint of a MemoryObj's layout metadata.

    Hashes the per-group shapes and dtypes L1 allocates with (falling back to
    the single ``shape``/``dtype`` when the lists are unset) and the memory
    format, so two objects of equal length but different layout differ.
    Under a serde wrapper the adapter sees only the serialized ``uint8``
    buffer, so serde settings of equal output size (fp8 ``e4m3fn`` vs
    ``e5m2``) are not told apart: a namespace needs one serde config.
    """
    shapes = metadata.shapes if metadata.shapes is not None else [metadata.shape]
    dtypes = metadata.dtypes if metadata.dtypes is not None else [metadata.dtype]
    text = repr(
        (
            FORMAT_VERSION,
            [tuple(int(d) for d in s) for s in shapes],
            [str(d) for d in dtypes],
            int(metadata.fmt.value),
        )
    )
    digest = hashlib.blake2b(text.encode(), digest_size=8).digest()
    return int.from_bytes(digest, "little")
