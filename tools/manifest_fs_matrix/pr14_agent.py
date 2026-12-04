"""agent.py on the Rust engine of LMCache/lmcache_l2_plugins PR #14.

That PR removes format.py, pool.py and peers.py; native.py wraps the engine's
OwnerPool and PeerSet with the Python classes' constructors and methods. This
puts small stand-ins for the removed modules in sys.modules so agent.py runs
unchanged against the engine. The late-data fault (scenario 6, s6l) patches
the Python write path and is not available: the agent refuses it.
"""

import mmap
import sys
import types

from lmcache_l2_plugins.manifest_fs import native


def _round_up(n: int, b: int) -> int:
    return -(-n // b) * b


def _aligned_buffer(n: int) -> mmap.mmap:
    return mmap.mmap(-1, _round_up(max(n, 1), mmap.PAGESIZE))


def _stub(name: str, **attrs) -> None:
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    sys.modules[name] = mod


_stub(
    "lmcache_l2_plugins.manifest_fs.format",
    key_hash=native.key_hash,
    round_up=_round_up,
    aligned_buffer=_aligned_buffer,
    pwrite_full=None,  # late data only
)
_stub("lmcache_l2_plugins.manifest_fs.pool", OwnerPool=native.OwnerPool, write_object=None)
_stub("lmcache_l2_plugins.manifest_fs.peers", PeerSet=native.PeerSet)

import agent as base  # noqa: E402 - after the stand-ins


def _no_late_data(delay_s: float = 0.05) -> None:
    raise NotImplementedError("late segment data patches the Python write path")


base.late_segment_data = _no_late_data

if __name__ == "__main__":
    base.main()
