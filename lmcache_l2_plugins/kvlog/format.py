# SPDX-License-Identifier: Apache-2.0
"""On-device format of a kvlog device.

A device holds two superblock copies, then fixed-size segments. A segment
starts with a header that carries the segment's epoch; objects follow, each
as a 4 KiB object header plus the payload, padded to the write alignment.
Recovery trusts an object only if its header checksum holds and its epoch
equals the segment's, so the stale tail of a reused segment is ignored.
Each header also records the payload's xxh3-64 hash, so a write torn by a
crash (or lost from a volatile device cache) is detected when the object is
first read after recovery.
"""

# Future
from __future__ import annotations

# Standard
from dataclasses import dataclass
import struct
import zlib

# Third Party
import xxhash

SUPERBLOCK_BYTES = 64 * 1024
SUPERBLOCK_OFFSETS = (0, SUPERBLOCK_BYTES)
# Segments start after the superblocks, on a 32 MiB discard boundary.
DATA_START = 32 * 1024 * 1024
SEGMENT_HEADER_BYTES = 16 * 1024
OBJECT_HEADER_BYTES = 4096
READ_ALIGN = 4096

_SB_MAGIC = b"KVLOGSB1"
_SEG_MAGIC = b"KVLOGSG1"
_OBJ_MAGIC = b"KVLOGOB1"
_DEL_MAGIC = b"KVLOGDL1"
FORMAT_VERSION = 4
# A tombstone is one 4 KiB record with no payload and no storage key.
TOMBSTONE_BYTES = 4096

# magic, version, pool name (32 B), device uuid (16 B), segment bytes,
# number of segments, write alignment, crc32
_SB_STRUCT = struct.Struct("<8sI32s16sQQI")
# magic, device uuid, segment index, epoch, crc32
_SEG_STRUCT = struct.Struct("<8s16sQQ")
# magic, epoch, payload length, identity hash (16 B), gang hash,
# payload xxh3-64, key length, record sequence
_OBJ_STRUCT = struct.Struct("<8sQQ16sQQHQ")
# Where read verification finds the identity and length in a raw header,
# and where a template gets its epoch and payload hash.
IDENT_SLICE = slice(24, 40)
LENGTH_SLICE = slice(16, 24)
_EPOCH_OFF = 8
_HASH_OFF = 48
_U64 = struct.Struct("<Q")
_CRC = struct.Struct("<I")


def round_up(n: int, align: int) -> int:
    """Round ``n`` up to a multiple of ``align``."""
    return (n + align - 1) // align * align


def identity_hash(storage_key: bytes) -> bytes:
    """Return the 16-byte hash that names an object on the device."""
    return xxhash.xxh3_128_digest(storage_key)


def gang_hash(model_name: str, world_size: int, chunk_hash: bytes, salt: str) -> int:
    """Return the hash shared by every rank and group object of a chunk."""
    h = xxhash.xxh3_64()
    h.update(model_name.encode())
    h.update(world_size.to_bytes(2, "little"))
    h.update(chunk_hash)
    h.update(salt.encode())
    return h.intdigest()


def object_span(payload_len: int, align: int) -> int:
    """Return the bytes an object occupies in a segment."""
    return round_up(OBJECT_HEADER_BYTES + payload_len, align)


def _with_crc(body: bytes, size: int) -> bytes:
    crc = zlib.crc32(body)
    out = body + _CRC.pack(crc)
    return out + b"\0" * (size - len(out))


def _check_crc(buf: bytes, body_len: int) -> bool:
    (crc,) = _CRC.unpack_from(buf, body_len)
    return zlib.crc32(buf[:body_len]) == crc


@dataclass(frozen=True)
class Superblock:
    pool_name: str
    device_uuid: bytes
    segment_bytes: int
    num_segments: int
    align: int

    def encode(self) -> bytes:
        name = self.pool_name.encode()
        if len(name) > 32:
            raise ValueError("pool_name must be at most 32 bytes")
        body = _SB_STRUCT.pack(
            _SB_MAGIC,
            FORMAT_VERSION,
            name.ljust(32, b"\0"),
            self.device_uuid,
            self.segment_bytes,
            self.num_segments,
            self.align,
        )
        return _with_crc(body, SUPERBLOCK_BYTES)

    @classmethod
    def decode(cls, buf: bytes) -> "Superblock | None":
        fields = _SB_STRUCT.unpack_from(buf)
        if fields[0] != _SB_MAGIC or not _check_crc(buf, _SB_STRUCT.size):
            return None
        if fields[1] != FORMAT_VERSION:
            raise ValueError(f"unsupported kvlog format version {fields[1]}")
        return cls(
            pool_name=fields[2].rstrip(b"\0").decode(),
            device_uuid=fields[3],
            segment_bytes=fields[4],
            num_segments=fields[5],
            align=fields[6],
        )


def encode_segment_header(device_uuid: bytes, seg: int, epoch: int) -> bytes:
    body = _SEG_STRUCT.pack(_SEG_MAGIC, device_uuid, seg, epoch)
    return _with_crc(body, SEGMENT_HEADER_BYTES)


def decode_segment_header(buf: bytes, device_uuid: bytes, seg: int) -> int | None:
    """Return the segment's epoch, or ``None`` if the header is not valid."""
    if len(buf) < _SEG_STRUCT.size + _CRC.size:
        return None
    magic, dev, idx, epoch = _SEG_STRUCT.unpack_from(buf)
    if magic != _SEG_MAGIC or not _check_crc(buf, _SEG_STRUCT.size):
        return None
    if dev != device_uuid or idx != seg:
        return None
    return epoch


def header_template(
    payload_len: int, ident: bytes, gang: int, storage_key: bytes, seq: int
) -> bytes:
    """Return a header body with the epoch and payload hash left at 0.

    ``finish_header`` fills them in place, so the write path packs no
    structs and allocates no 4 KiB header per object.
    """
    body = (
        _OBJ_STRUCT.pack(
            _OBJ_MAGIC, 0, payload_len, ident, gang, 0, len(storage_key), seq
        )
        + storage_key
    )
    if len(body) + _CRC.size > OBJECT_HEADER_BYTES:
        raise ValueError("storage key does not fit in the object header")
    return body


def tombstone_template(ident: bytes, seq: int) -> bytes:
    """Return a tombstone body with the epoch left at 0.

    ``finish_tombstone`` fills the epoch and checksum in place.
    """
    return _OBJ_STRUCT.pack(_DEL_MAGIC, 0, 0, ident, 0, 0, 0, seq)


def finish_tombstone(buf: memoryview, template: bytes, epoch: int) -> None:
    """Write a complete tombstone into ``buf`` from ``template``."""
    n = len(template)
    buf[:n] = template
    _U64.pack_into(buf, _EPOCH_OFF, epoch)
    _CRC.pack_into(buf, n, zlib.crc32(buf[:n]))


def finish_header(buf: memoryview, template: bytes, epoch: int, phash: int) -> None:
    """Write a complete header into ``buf`` from ``template``."""
    n = len(template)
    buf[:n] = template
    _U64.pack_into(buf, _EPOCH_OFF, epoch)
    _U64.pack_into(buf, _HASH_OFF, phash)
    _CRC.pack_into(buf, n, zlib.crc32(buf[:n]))


def payload_hash(payload) -> int:
    """Return the payload checksum stored in the object header."""
    return xxhash.xxh3_64_intdigest(payload)


def record_span(header: "ObjectHeader", align: int) -> int:
    """Return the bytes a record occupies in a segment."""
    if header.is_delete:
        return TOMBSTONE_BYTES
    return object_span(header.payload_len, align)


@dataclass(frozen=True)
class ObjectHeader:
    """Names an object (or a tombstone) and records its sequence."""

    epoch: int
    payload_len: int
    ident: bytes
    gang: int
    storage_key: bytes
    payload_hash: int = 0
    seq: int = 0
    is_delete: bool = False

    def encode(self) -> bytes:
        magic = _DEL_MAGIC if self.is_delete else _OBJ_MAGIC
        body = (
            _OBJ_STRUCT.pack(
                magic,
                self.epoch,
                self.payload_len,
                self.ident,
                self.gang,
                self.payload_hash,
                len(self.storage_key),
                self.seq,
            )
            + self.storage_key
        )
        if len(body) + _CRC.size > OBJECT_HEADER_BYTES:
            raise ValueError("storage key does not fit in the object header")
        return _with_crc(body, OBJECT_HEADER_BYTES)

    @classmethod
    def decode(cls, buf: bytes | memoryview) -> "ObjectHeader | None":
        if len(buf) < OBJECT_HEADER_BYTES:
            return None
        fields = _OBJ_STRUCT.unpack_from(buf)
        magic, epoch, payload_len, ident, gang, phash, key_len, seq = fields
        if magic != _OBJ_MAGIC and magic != _DEL_MAGIC:
            return None
        is_delete = magic == _DEL_MAGIC
        if is_delete and (payload_len != 0 or key_len != 0):
            return None
        body_len = _OBJ_STRUCT.size + key_len
        if body_len + _CRC.size > OBJECT_HEADER_BYTES:
            return None
        raw = bytes(buf[: body_len + _CRC.size])
        if not _check_crc(raw, body_len):
            return None
        return cls(
            epoch=epoch,
            payload_len=payload_len,
            ident=ident,
            gang=gang,
            storage_key=raw[_OBJ_STRUCT.size : body_len],
            payload_hash=phash,
            seq=seq,
            is_delete=is_delete,
        )
