# SPDX-License-Identifier: Apache-2.0
"""Config of the kvlog L2 adapter (``KvlogL2AdapterConfig``)."""

# Standard
import os

# Third Party
from lmcache.v1.distributed.l2_adapters.config import L2AdapterConfigBase

_PLACEMENTS = ("psp", "hash")
READ_ALIGN = 4096  # O_DIRECT alignment; align_bytes must be a multiple


class KvlogL2AdapterConfig(L2AdapterConfigBase):
    """Config for the kvlog multi-NVMe L2 adapter.

    Fields:
    - pool_name: name written to every device; a device from another pool
      is refused.
    - devices: list of whole block devices (or files, for tests).
    - capacity_bytes: bytes used per device, 0 = the whole device.
    - format_if_empty: format devices that have no kvlog superblock. This
      destroys their contents; the default refuses them.
    - segment_bytes: segment size (default 1 GiB, a 32 MiB multiple).
    - align_bytes: write alignment (default 16 KiB).
    - use_odirect: open devices with O_DIRECT (default true).
    - placement: ``psp`` (default) or ``hash`` (for comparison).
    - stripe_width: devices one chain spreads over, 0 = all (default 0).
      Smaller windows limit how many chains one device failure truncates.
    - stripe_unit_target_bytes: largest extent of consecutive chunks of one
      rank kept on one device (default 8 MiB).
    - io_threads_per_device: 0 starts no I/O ring; any other value starts
      one ring per device (default 4). The engine derives the ring depth.
    - max_inflight_bytes_per_device: read bytes, and separately write
      bytes, handed to a device at once (default 64 MiB: a drive needs
      32-64 MiB of random reads in flight to reach its bandwidth), so a
      long write stream never blocks reads.
    - write_age_ms: a write waiting this long is dispatched ahead of reads
      (default 50), so a continuous read stream cannot starve stores.
    - reclaim_low_watermark / reclaim_high_watermark: free segment fractions
      that start and stop reclaim (default 0.05 / 0.08).
    - reclaim_lock_wait_ms: how long reclaim waits for a locked segment.
    - chain_hint_ttl_sec / chain_hint_max: lifetime and bound of the
      placement hints recorded at lookup.
    - fail_threshold: consecutive I/O errors that fail a device.
    - delete_wait_ms: how long delete waits for earlier-seq stores to land
      before giving up and letting the caller retry (default 2000).
    - verify_payload_on_read: check every loaded payload against its hash
      (default false). Torn writes are caught at recovery either way.
    """

    def __init__(
        self,
        pool_name: str,
        devices: list[str],
        capacity_bytes: int = 0,
        format_if_empty: bool = False,
        segment_bytes: int = 1 << 30,
        align_bytes: int = 16 << 10,
        use_odirect: bool = True,
        placement: str = "psp",
        stripe_width: int = 0,
        stripe_unit_target_bytes: int = 8 << 20,
        io_threads_per_device: int = 4,
        max_inflight_bytes_per_device: int = 64 << 20,
        write_age_ms: int = 50,
        reclaim_low_watermark: float = 0.05,
        reclaim_high_watermark: float = 0.08,
        reclaim_lock_wait_ms: int = 200,
        chain_hint_ttl_sec: float = 300.0,
        chain_hint_max: int = 1 << 20,
        fail_threshold: int = 8,
        delete_wait_ms: int = 2000,
        verify_payload_on_read: bool = False,
    ):
        super().__init__()
        self.pool_name = pool_name
        self.devices = devices
        self.capacity_bytes = capacity_bytes
        self.format_if_empty = format_if_empty
        self.segment_bytes = segment_bytes
        self.align_bytes = align_bytes
        self.use_odirect = use_odirect
        self.placement = placement
        self.stripe_width = stripe_width
        self.stripe_unit_target_bytes = stripe_unit_target_bytes
        self.io_threads_per_device = io_threads_per_device
        self.max_inflight_bytes_per_device = max_inflight_bytes_per_device
        self.write_age_ms = write_age_ms
        self.reclaim_low_watermark = reclaim_low_watermark
        self.reclaim_high_watermark = reclaim_high_watermark
        self.reclaim_lock_wait_ms = reclaim_lock_wait_ms
        self.chain_hint_ttl_sec = chain_hint_ttl_sec
        self.chain_hint_max = chain_hint_max
        self.fail_threshold = fail_threshold
        self.delete_wait_ms = delete_wait_ms
        self.verify_payload_on_read = verify_payload_on_read

    @classmethod
    def from_dict(cls, d: dict) -> "KvlogL2AdapterConfig":
        def pos_int(name: str, default: int, allow_zero: bool = False) -> int:
            v = d.get(name, default)
            if isinstance(v, bool) or not isinstance(v, int):
                raise ValueError(f"{name} must be an integer")
            if v < 0 or (v == 0 and not allow_zero):
                raise ValueError(f"{name} must be positive")
            return v

        def boolean(name: str, default: bool) -> bool:
            v = d.get(name, default)
            if not isinstance(v, bool):
                raise ValueError(f"{name} must be a boolean")
            return v

        def fraction(name: str, default: float) -> float:
            v = d.get(name, default)
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                raise ValueError(f"{name} must be a number")
            if not 0 < v < 1:
                raise ValueError(f"{name} must be in (0, 1)")
            return float(v)

        pool_name = d.get("pool_name")
        if not isinstance(pool_name, str) or not 0 < len(pool_name.encode()) <= 32:
            raise ValueError("pool_name must be a string of 1 to 32 bytes")
        devices = d.get("devices")
        if (
            not isinstance(devices, list)
            or not devices
            or not all(isinstance(p, str) and p for p in devices)
        ):
            raise ValueError("devices must be a non-empty list of paths")
        if len({os.path.realpath(p) for p in devices}) != len(devices):
            raise ValueError("devices must not repeat")
        placement = d.get("placement", "psp")
        if placement not in _PLACEMENTS:
            raise ValueError(f"placement must be one of {_PLACEMENTS}")
        stripe_width = pos_int("stripe_width", 0, allow_zero=True)
        if stripe_width > len(devices):
            raise ValueError("stripe_width must not exceed the number of devices")
        align = pos_int("align_bytes", 16 << 10)
        if align % READ_ALIGN or align & (align - 1):
            raise ValueError("align_bytes must be a power of two >= 4096")
        segment_bytes = pos_int("segment_bytes", 1 << 30)
        if segment_bytes % (32 << 20):
            raise ValueError("segment_bytes must be a multiple of 32 MiB")
        low = fraction("reclaim_low_watermark", 0.05)
        high = fraction("reclaim_high_watermark", 0.08)
        if high <= low:
            raise ValueError("reclaim_high_watermark must exceed the low one")
        ttl = d.get("chain_hint_ttl_sec", 300.0)
        # `not ttl > 0` also refuses NaN; an infinite ttl never expires.
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not ttl > 0:
            raise ValueError("chain_hint_ttl_sec must be positive")
        return cls(
            pool_name=pool_name,
            devices=list(devices),
            capacity_bytes=pos_int("capacity_bytes", 0, allow_zero=True),
            format_if_empty=boolean("format_if_empty", False),
            segment_bytes=segment_bytes,
            align_bytes=align,
            use_odirect=boolean("use_odirect", True),
            placement=placement,
            stripe_width=stripe_width,
            stripe_unit_target_bytes=pos_int("stripe_unit_target_bytes", 8 << 20),
            io_threads_per_device=pos_int("io_threads_per_device", 4),
            max_inflight_bytes_per_device=pos_int(
                "max_inflight_bytes_per_device", 64 << 20
            ),
            write_age_ms=pos_int("write_age_ms", 50, True),
            reclaim_low_watermark=low,
            reclaim_high_watermark=high,
            reclaim_lock_wait_ms=pos_int("reclaim_lock_wait_ms", 200, True),
            chain_hint_ttl_sec=float(ttl),
            chain_hint_max=pos_int("chain_hint_max", 1 << 20),
            fail_threshold=pos_int("fail_threshold", 8),
            delete_wait_ms=pos_int("delete_wait_ms", 2000, True),
            verify_payload_on_read=boolean("verify_payload_on_read", False),
        )

    @classmethod
    def help(cls) -> str:
        return (
            "kvlog L2 adapter config fields:\n"
            "- pool_name (str): pool written to every device (required)\n"
            "- devices (list[str]): whole block devices or files (required)\n"
            "- capacity_bytes (int): bytes used per device, 0 = all\n"
            "- format_if_empty (bool): format devices without a kvlog "
            "superblock, destroying their contents (default false)\n"
            "- segment_bytes (int): segment size (default 1 GiB)\n"
            "- align_bytes (int): write alignment (default 16 KiB)\n"
            "- use_odirect (bool): open devices with O_DIRECT (default true)\n"
            "- placement (str): 'psp' (default) or 'hash'\n"
            "- stripe_width (int): devices per chain, 0 = all (default 0)\n"
            "- stripe_unit_target_bytes (int): default 8 MiB\n"
            "- io_threads_per_device (int): default 4\n"
            "- max_inflight_bytes_per_device (int): default 64 MiB\n"
            "- reclaim_low_watermark, reclaim_high_watermark (float): "
            "default 0.05, 0.08\n"
            "- reclaim_lock_wait_ms (int): default 200\n"
            "- chain_hint_ttl_sec (float), chain_hint_max (int)\n"
            "- fail_threshold (int): default 8\n"
            "- verify_payload_on_read (bool): default false\n"
        )
