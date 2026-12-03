# SPDX-License-Identifier: Apache-2.0
"""The Rust ``NativeEngine`` behind a small test interface.

Used by ``test_crash_seeds.py`` and the crash writer subprocess. Keys are
storage-key strings (``encode_storage_key(key)``); payloads are bytes.
"""

# Standard
import hashlib
import os
import time

SEG = 32 << 20
DATA_START = 32 << 20  # format.DATA_START
CLEAN_OFFSET = 128 << 10  # device.CLEAN_OFFSET
POOL = "diff"


def payload(skey: str, version: int, size: int) -> bytes:
    """Deterministic payload of one stored version of ``skey``."""
    seed = hashlib.blake2b(f"{skey}#{version}".encode(), digest_size=32).digest()
    return (seed * (size // 32 + 1))[:size]


def make_devices(root, n: int, segments: int) -> list[str]:
    """Sparse device files under ``root`` (never a block device)."""
    os.makedirs(root, exist_ok=True)
    paths = []
    for i in range(n):
        p = os.path.join(str(root), f"dev{i}")
        with open(p, "wb") as f:
            f.truncate(DATA_START + segments * SEG)
        paths.append(p)
    return paths


def config(paths: list[str], **overrides) -> dict:
    d = {
        "pool_name": POOL,
        "devices": list(paths),
        "format_if_empty": True,
        "segment_bytes": SEG,
        "use_odirect": False,
        "io_threads_per_device": 1,
    }
    d.update(overrides)
    return d


class RustEngine:
    """The Rust ``kvlog_native.NativeEngine``."""

    name = "rust"

    def __init__(self, cfg: dict) -> None:
        # Third Party
        import kvlog_native

        self.e = kvlog_native.NativeEngine(**cfg)
        self._store_done: dict[int, int] = {}
        self._load_done: dict[int, list[bool]] = {}

    @staticmethod
    def _b(skeys):
        return [s.encode() for s in skeys]

    def submit_store(self, skeys, datas) -> int:
        self._held = [bytearray(d) for d in datas]
        return self.e.submit_store(self._b(skeys), self._held, list(skeys))

    def wait_store(self, tid) -> int:
        deadline = time.monotonic() + 30
        while tid not in self._store_done:
            for t, ok, n in self.e.pop_store_results():
                self._store_done[t] = n if ok else -1
            assert time.monotonic() < deadline, "timed out waiting for a store"
            time.sleep(0.0005)
        return self._store_done.pop(tid)

    def store(self, skeys, datas) -> int:
        return self.wait_store(self.submit_store(skeys, datas))

    def lookup(self, skeys) -> list[bool]:
        return list(self.e.lookup_and_lock(self._b(skeys))[1])

    def load(self, skeys, sizes) -> tuple[list[bool], list[bytes]]:
        bufs = [bytearray(s) for s in sizes]
        tid = self.e.submit_load(self._b(skeys), bufs, list(skeys))
        deadline = time.monotonic() + 30
        while tid not in self._load_done:
            for t, hits in self.e.pop_load_results():
                self._load_done[t] = list(hits)
            assert time.monotonic() < deadline, "timed out waiting for a load"
            time.sleep(0.0005)
        return self._load_done.pop(tid), [bytes(b) for b in bufs]

    def unlock(self, skeys) -> None:
        self.e.unlock(self._b(skeys))

    def touch(self, skeys) -> None:
        self.e.touch(self._b(skeys))

    def delete(self, skeys) -> None:
        self.e.delete(self._b(skeys))

    def reclaim_once(self, low: float, high: float) -> bool:
        return self.e._reclaim_once(low, high)

    def events(self):
        # Store and load events carry the names passed above (the string
        # keys, picked by the engine's key positions); others carry bytes.
        return [
            (kind, [k if named else bytes(k).decode() for k in keys], list(sizes))
            for kind, keys, sizes, named in self.e.pop_events()
        ]

    def usage(self) -> tuple[int, int, dict[str, int]]:
        used, cap, salts = self.e.usage()
        return used, cap, dict(salts)

    def live(self) -> dict[str, int]:
        return {bytes(k).decode(): s for k, s in self.e.list_keys()}

    def status(self) -> dict:
        return self.e.status()

    def close(self) -> None:
        self.e.close()


ENGINES = {"rust": RustEngine}


def settle(eng, quiet: float = 0.3, timeout: float = 20.0) -> None:
    """Wait until the reclaimer and the queues stop changing the state."""

    def sig():
        s = eng.status()
        return (
            s["objects"],
            tuple(sorted(s["stats"].items())),
            tuple(
                (d["free_fraction"], d["queued_reads"], d["queued_writes"])
                for d in s["devices"]
            ),
        )

    deadline = time.monotonic() + timeout
    last, since = sig(), time.monotonic()
    while time.monotonic() < deadline:
        time.sleep(0.05)
        cur = sig()
        if cur != last:
            last, since = cur, time.monotonic()
        elif time.monotonic() - since >= quiet:
            return
    raise AssertionError(f"{eng.name} did not settle")
