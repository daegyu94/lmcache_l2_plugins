# SPDX-License-Identifier: Apache-2.0
"""On-disk format of a posix_dfs namespace, plus startup filesystem checks.

Everything here is pure encoding, decoding and probing; the owner and reader
protocols live in ``pool.py`` and ``peers.py``. The layout is described in
``docs/design/posix_dfs/shared-l2.md``::

    <root>/registry                 4 KiB blocks, one per pool id
    <root>/pools/<id>/super         two 4 KiB copies, then one probe block
    <root>/pools/<id>/data.<k>      sparse data files holding the slabs
    <root>/pools/<id>/log.<e>.<n>   manifest: sealed 4 KiB blocks of records

Every block that another process reads ends with a CRC, so a torn or
unwritten (zero) block is always detected as invalid.
"""

# Future
from __future__ import annotations

# Standard
from dataclasses import dataclass
from typing import Any, Callable, Optional
import errno
import hashlib
import mmap
import os
import struct
import zlib

try:
    # Third Party
    from isal.isal_zlib import crc32 as _crc32
except ImportError:  # isal is the optional fast path; the values are identical.
    _crc32 = zlib.crc32

BLOCK = 4096
FORMAT_VERSION = 1
MAX_EXTENTS = 8
O_DIRECT = getattr(os, "O_DIRECT", 0)

SUPER_MAGIC = b"DFSPSUP2"
OBJ_MAGIC = b"DFSPOBJ2"
LOG_MAGIC = b"DFSL"

REC_PUT, REC_DEL, REC_SLAB = 1, 2, 3
# Types >= 0x80 are skippable: ``type u8, nbytes u16, body[nbytes]``. A reader
# that does not know one skips it; an unknown type below 0x80 fails closed.
# Only records that a reader may ignore without serving wrong bytes (requests,
# hints) may be skippable. They are appended and synced like PUT and DEL.
REC_SKIPPABLE = 0x80

# Filesystems on which buffered I/O is as coherent as O_DIRECT (one host, no
# page cache below the VFS), so an O_DIRECT refusal may fall back to it.
BUFFERED_OK_FSTYPES = frozenset({"tmpfs", "ramfs"})
LOCAL_FSTYPES = frozenset({"ext4", "xfs", "btrfs", "tmpfs", "ramfs"})
# A returned O_DIRECT write is stable here (NFS v4 on a sync export, kernel
# CephFS), or every reader shares the host (local filesystems), so log appends
# are not synced. Elsewhere (GlusterFS, ceph-fuse, GPFS, unknown) a returned
# write can be lost while the owner runs on, and a lost append leaves a hole
# that hides later DELs from rebuilding readers, so each append is synced.
# Data is never synced before its PUT: data a reader cannot see yet, or that a
# crash lost, fails validation and is a miss.
UNSYNCED_LOG_FSTYPES = LOCAL_FSTYPES | {"nfs", "nfs4", "ceph"}
# Filesystems whose st_blksize reports the block or stripe size that extents
# should be aligned to (Lustre always reports 4 MiB, so it is not listed).
BLKSIZE_FSTYPES = frozenset({"gpfs", "ceph", "fuse.ceph-fuse"})
BEEGFS_PROC = "/proc/fs/beegfs"

_SUPER = struct.Struct("<8sIIQIIQQQIB64s")
_HDR = struct.Struct("<8sI16sQQQQIB")
_EXT = struct.Struct("<BII")
_PUT = struct.Struct("<B16sQQQQIB")
_DEL = struct.Struct("<BQ16s")
_SLAB = struct.Struct("<BBIB")
_SKIP = struct.Struct("<BH")
_KEYLEN = struct.Struct("<H")
_BLK = struct.Struct("<4sIQHH")
_CRC = struct.Struct("<I")
_BODY_END = BLOCK - _CRC.size
# Longest storage key a PUT can carry: a record never spans blocks.
MAX_KEY_BYTES = _BODY_END - _BLK.size - _PUT.size - _EXT.size - _KEYLEN.size


class PoolBusyError(RuntimeError):
    """Another owner (this process or another) holds the pool."""


class PoolMismatchError(RuntimeError):
    """The pool on disk has a different geometry or format version."""


class PoolCorruptError(RuntimeError):
    """The pool directory is not empty but has no valid superblock."""


class MountRefusedError(RuntimeError):
    """The filesystem holding ``root`` cannot provide the cluster-wide locks or
    the cross-client visibility the pool needs."""


def crc32(data: Any, seed: int = 0) -> int:
    """CRC-32 (IEEE) of a bytes-like object; releases the GIL on large inputs."""
    return _crc32(data, seed) & 0xFFFFFFFF


def key_hash(storage_key: str) -> bytes:
    """Return the 128-bit hash of ``encode_storage_key(key)``."""
    return hashlib.blake2b(storage_key.encode(), digest_size=16).digest()


def payload_seed(gen: int, khash: bytes) -> int:
    """CRC seed binding a payload to its object, so foreign bytes never match."""
    return crc32(struct.pack("<Q", gen) + khash)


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


def aligned_buffer(size: int) -> mmap.mmap:
    """Return a zeroed, page-aligned buffer of ``size`` bytes for O_DIRECT."""
    return mmap.mmap(-1, max(size, BLOCK))


def round_up(n: int, unit: int) -> int:
    """Round ``n`` up to a multiple of ``unit``."""
    return -(-n // unit) * unit


def seal(body: bytes) -> bytes:
    """Pad ``body`` to one block and put its CRC in the block's last 4 bytes."""
    if len(body) > _BODY_END:
        raise ValueError("block body too large: %d" % len(body))
    padded = body.ljust(_BODY_END, b"\0")
    return padded + _CRC.pack(crc32(padded))


def unseal(block: Any) -> Optional[memoryview]:
    """Return the body of a sealed block, or None if its CRC does not match."""
    view = memoryview(block)[:BLOCK]
    if len(view) < BLOCK:
        return None
    (want,) = _CRC.unpack_from(view, _BODY_END)
    body = view[:_BODY_END]
    return body if crc32(body) == want else None


@dataclass(frozen=True, slots=True)
class Entry:
    """Location and identity of one stored object.

    ``off`` and ``alloc`` are in bytes: the extent ``[off, off + alloc)`` of
    data file ``file`` holds the 4 KiB header and the padded payload.
    """

    gen: int
    ns_gen: int
    length: int
    fmt_fp: int
    crc: int
    file: int
    off: int
    alloc: int


@dataclass(frozen=True, slots=True)
class Super:
    """One copy of a pool superblock."""

    align_bytes: int
    slab_bytes: int
    nfiles: int
    epoch: int
    boot_nonce: int
    seq: int
    heartbeat_ctr: int
    grace_ms: int
    clean_close: bool
    log_name: str
    version: int = FORMAT_VERSION

    def encode(self) -> bytes:
        """Return the sealed 4 KiB block for this copy."""
        return seal(
            _SUPER.pack(
                SUPER_MAGIC,
                self.version,
                self.align_bytes,
                self.slab_bytes,
                self.nfiles,
                self.epoch,
                self.boot_nonce,
                self.seq,
                self.heartbeat_ctr,
                self.grace_ms,
                int(self.clean_close),
                self.log_name.encode(),
            )
        )

    @classmethod
    def decode(cls, block: Any) -> Optional["Super"]:
        """Decode one copy; None when it is torn, unwritten or foreign."""
        body = unseal(block)
        if body is None:
            return None
        f = _SUPER.unpack_from(body)
        if f[0] != SUPER_MAGIC:
            return None
        return cls(
            version=f[1],
            align_bytes=f[2],
            slab_bytes=f[3],
            nfiles=f[4],
            epoch=f[5],
            boot_nonce=f[6],
            seq=f[7],
            heartbeat_ctr=f[8],
            grace_ms=f[9],
            clean_close=bool(f[10]),
            log_name=f[11].rstrip(b"\0").decode(),
        )


def read_super(fd: int) -> Optional[Super]:
    """Read both superblock copies in one read; return the newest valid one."""
    buf = aligned_buffer(2 * BLOCK)
    n = os.preadv(fd, [buf], 0)
    copies = [Super.decode(buf[i * BLOCK : (i + 1) * BLOCK]) for i in range(n // BLOCK)]
    valid = [c for c in copies if c is not None]
    return max(valid, key=lambda c: (c.epoch, c.seq)) if valid else None


def write_super(fd: int, sb: Super) -> None:
    """Write ``sb`` over the older copy (``seq % 2``) and make it durable.

    Every write carries the full state, so a torn copy always leaves the other,
    complete one as the newest valid copy. A short write raises EIO.
    """
    buf = aligned_buffer(BLOCK)
    buf[:] = sb.encode()
    pwrite_full(fd, [buf], (sb.seq % 2) * BLOCK, BLOCK)
    os.fdatasync(fd)


def encode_header(khash: bytes, e: Entry) -> bytes:
    """Return the sealed 4 KiB object header for entry ``e``."""
    ext = _EXT.pack(e.file, e.off // BLOCK, e.alloc // BLOCK)
    ext += bytes(_EXT.size * (MAX_EXTENTS - 1))
    return seal(
        _HDR.pack(
            OBJ_MAGIC,
            FORMAT_VERSION,
            khash,
            e.gen,
            e.ns_gen,
            e.length,
            e.fmt_fp,
            e.crc,
            1,
        )
        + ext
    )


def header_matches(block: Any, khash: bytes, e: Entry) -> Optional[str]:
    """Check an object header against its index entry.

    Returns:
        None when every field matches, else the miss reason (``"header"``
        for a torn or foreign block, ``"format"`` for an unknown version,
        ``"generation"`` for any field that differs).
    """
    body = unseal(block)
    if body is None:
        return "header"
    f = _HDR.unpack_from(body)
    if f[0] != OBJ_MAGIC:
        return "header"
    if f[1] != FORMAT_VERSION or f[8] != 1:
        return "format"
    ext = _EXT.unpack_from(body, _HDR.size)
    want = (khash, e.gen, e.ns_gen, e.length, e.fmt_fp, e.crc)
    if f[2:8] != want or ext != (e.file, e.off // BLOCK, e.alloc // BLOCK):
        return "generation"
    return None


def encode_put(khash: bytes, e: Entry, storage_key: str) -> bytes:
    """Encode a PUT record."""
    key = storage_key.encode()
    return (
        _PUT.pack(REC_PUT, khash, e.gen, e.ns_gen, e.length, e.fmt_fp, e.crc, 1)
        + _EXT.pack(e.file, e.off // BLOCK, e.alloc // BLOCK)
        + _KEYLEN.pack(len(key))
        + key
    )


def encode_del(gen: int, khash: bytes) -> bytes:
    """Encode a DEL record."""
    return _DEL.pack(REC_DEL, gen, khash)


# A parsed record: ("put", khash, Entry, storage_key) or ("del", khash, gen).
Record = tuple


def pack_blocks(records: list[bytes], epoch: int, first_block: int) -> bytes:
    """Pack encoded records into sealed log blocks starting at ``first_block``.

    Records never span blocks; a batch always starts a fresh block.
    """
    out: list[bytes] = []
    cur: list[bytes] = []
    room = _BODY_END - _BLK.size

    def flush() -> None:
        body = b"".join(cur)
        head = _BLK.pack(LOG_MAGIC, epoch, first_block + len(out), len(cur), len(body))
        out.append(seal(head + body))
        cur.clear()

    used = 0
    for rec in records:
        if len(rec) > room:
            raise ValueError("record too large for one block: %d" % len(rec))
        if used + len(rec) > room:
            flush()
            used = 0
        cur.append(rec)
        used += len(rec)
    if cur:
        flush()
    return b"".join(out)


def parse_block(
    block: Any, epoch: int, block_no: int, keys: bool = True
) -> Optional[list[Record]]:
    """Decode one log block; None when it is invalid (the end of the log).

    Readers pass ``keys=False`` to skip decoding key strings (they index by
    key hash).

    Raises:
        ValueError: The block is valid but malformed or holds an unknown
            record type below ``REC_SKIPPABLE``; the caller must fail closed
            for the whole pool. Unknown skippable records are skipped.
    """
    try:
        return _parse_block(block, epoch, block_no, keys)
    except (struct.error, IndexError) as err:
        raise ValueError("malformed log block %d: %s" % (block_no, err)) from err


def _parse_block(
    block: Any, epoch: int, block_no: int, keys: bool
) -> Optional[list[Record]]:
    body = unseal(block)
    if body is None:
        return None
    magic, blk_epoch, no, nrec, nbytes = _BLK.unpack_from(body)
    if magic != LOG_MAGIC or blk_epoch != epoch or no != block_no:
        return None
    recs: list[Record] = []
    pos = _BLK.size
    end = pos + nbytes
    for _ in range(nrec):
        kind = body[pos]
        if kind == REC_PUT:
            _, khash, gen, ns_gen, length, fp, crc, n = _PUT.unpack_from(body, pos)
            pos += _PUT.size
            if n != 1:
                raise ValueError("unsupported extent count %d" % n)
            file, off, alloc = _EXT.unpack_from(body, pos)
            pos += _EXT.size
            (klen,) = _KEYLEN.unpack_from(body, pos)
            pos += _KEYLEN.size
            key = bytes(body[pos : pos + klen]).decode() if keys else ""
            pos += klen
            e = Entry(gen, ns_gen, length, fp, crc, file, off * BLOCK, alloc * BLOCK)
            recs.append(("put", bytes(khash), e, key))
        elif kind == REC_DEL:
            _, gen, khash = _DEL.unpack_from(body, pos)
            pos += _DEL.size
            recs.append(("del", bytes(khash), gen))
        elif kind == REC_SLAB:
            pos += _SLAB.size  # reserved for slab drain (PR 4); never written yet
        elif kind >= REC_SKIPPABLE:
            _, n = _SKIP.unpack_from(body, pos)
            pos += _SKIP.size + n  # past the block end: the length check fails
        else:
            raise ValueError("unknown record type %d" % kind)
    if pos != end:
        raise ValueError("log block %d length mismatch" % block_no)
    return recs


def read_blocks(
    fd: int, first: int, max_blocks: int, decode: Callable[[Any, int], Any]
) -> tuple[list[Any], int, bool]:
    """Decode blocks from ``first`` until ``decode`` returns None.

    Reads 1 block first and doubles while every block is valid, so polling
    an unchanged tail costs one small read.

    Returns:
        ``(decoded, next_block, reached_end)``. ``reached_end`` is False when
        ``max_blocks`` were read without meeting an invalid block: the
        caller has not seen the tail.
    """
    out: list[Any] = []
    block_no, want = first, 1
    while block_no - first < max_blocks:
        want = min(want, max_blocks - (block_no - first))
        buf = aligned_buffer(want * BLOCK)
        n = os.preadv(fd, [buf], block_no * BLOCK)
        for i in range(n // BLOCK):
            got = decode(buf[i * BLOCK : (i + 1) * BLOCK], block_no)
            if got is None:
                return out, block_no, True
            out.append(got)
            block_no += 1
        if n < want * BLOCK:
            return out, block_no, True
        want *= 2
    return out, block_no, False


def read_log(
    fd: int, epoch: int, first_block: int, max_blocks: int, keys: bool = True
) -> tuple[list[Record], int, bool]:
    """``read_blocks`` over log blocks, flattened to records.

    Raises:
        ValueError: A valid block is malformed or has an unknown record type.
    """
    blocks, nxt, end = read_blocks(
        fd, first_block, max_blocks, lambda b, n: parse_block(b, epoch, n, keys)
    )
    return [r for blk in blocks for r in blk], nxt, end


def pwrite_full(fd: int, bufs: list[Any], offset: int, total: int) -> None:
    """``pwritev`` that treats a short write as EIO.

    O_DIRECT writes are never retried piecemeal: a short count means the
    device or server failed, and the extent is abandoned.
    """
    n = os.pwritev(fd, bufs, offset)
    if n != total:
        raise OSError(errno.EIO, "short write: %d of %d bytes" % (n, total))


def _unescape(field: str) -> str:
    """Decode the octal escapes (``\\040`` etc.) used in mountinfo fields."""
    out, i = [], 0
    while i < len(field):
        if field[i] == "\\" and field[i + 1 : i + 4].isdigit() and i + 4 <= len(field):
            out.append(chr(int(field[i + 1 : i + 4], 8)))
            i += 4
        else:
            out.append(field[i])
            i += 1
    return "".join(out)


@dataclass(frozen=True)
class MountInfo:
    """The mount holding a path, from ``/proc/self/mountinfo``."""

    mount_point: str
    fstype: str
    options: frozenset[str]


def find_mount(path: str, mountinfo: str) -> MountInfo:
    """Return the mount (longest mount-point prefix) that holds ``path``.

    Raises:
        MountRefusedError: No mount covers ``path``.
    """
    best: Optional[MountInfo] = None
    for line in mountinfo.splitlines():
        pre, sep, post = line.partition(" - ")
        if not sep:
            continue
        fields, tail = pre.split(), post.split()
        if len(fields) < 6 or len(tail) < 3:
            continue
        mp = _unescape(fields[4])
        inside = path == mp or path.startswith(mp.rstrip("/") + "/")
        if not inside or (best is not None and len(mp) < len(best.mount_point)):
            continue
        opts = frozenset(fields[5].split(",")) | frozenset(tail[2].split(","))
        best = MountInfo(mp, tail[0], opts)
    if best is None:
        raise MountRefusedError("no mount found for %s" % path)
    return best


def _beegfs_flags(info: MountInfo, proc_dir: str) -> dict[str, Optional[bool]]:
    """Return ``tuneUseGlobalFileLocks`` and ``tuneRemoteFSync`` of the BeeGFS
    client serving ``info``; a value is None when it is unknown.

    The client writes its config to ``<proc_dir>/<session>/config`` as
    ``key = value`` lines, one directory per mount. A mount's ``cfgFile=``
    option selects the sessions with that ``cfgFile``; when it matches none
    (or is absent), every session counts. A value is known only when all the
    counted sessions agree.
    """
    cfg = next((o[8:] for o in info.options if o.startswith("cfgFile=")), None)
    confs = []
    try:
        sessions = os.listdir(proc_dir)
    except OSError:
        sessions = []
    for session in sessions:
        try:
            with open(os.path.join(proc_dir, session, "config"), encoding="utf-8") as f:
                lines = f.read().splitlines()
        except OSError:
            continue
        confs.append(
            dict(
                (k.strip(), v.strip())
                for k, _, v in (ln.partition("=") for ln in lines)
            )
        )
    mine = [c for c in confs if cfg is not None and c.get("cfgFile") == cfg] or confs
    out: dict[str, Optional[bool]] = {}
    for key in ("tuneUseGlobalFileLocks", "tuneRemoteFSync"):
        seen = {c.get(key) == "1" for c in mine if c.get(key) in ("0", "1")}
        known = len(seen) == 1 and all(c.get(key) in ("0", "1") for c in mine)
        out[key] = seen.pop() if known else None
    return out


def check_mount(info: MountInfo, beegfs_proc: str = BEEGFS_PROC) -> list[str]:
    """Refuse mounts that cannot fence one writer or show writes to peers;
    return warnings.

    Refused: NFS v2/v3 (NLM has no lease, so a dead owner's lock never
    expires), NFS with ``nolock`` or a ``local_lock`` other than ``none``,
    Lustre without ``flock``, BeeGFS with ``tuneUseGlobalFileLocks`` off
    (fcntl locks are then node-local) or ``tuneRemoteFSync`` off (the log
    append and ``super`` syncs stay on the client), and JuiceFS
    (close-to-open: an open fd does not see another client's overwrite, so
    readers would not see a peer's new super, log blocks or objects).

    Args:
        info: The mount holding the namespace.
        beegfs_proc: Where the BeeGFS client publishes its config.

    Returns:
        Warning lines for filesystems that need options checked by hand or
        that were not validated (GPFS, Lustre, BeeGFS whose config
        cannot be read, other FUSE and unknown types); empty for NFS v4,
        kernel CephFS and local filesystems.

    Raises:
        MountRefusedError: The mount cannot fence a single writer, or a
            reader's open fd would not see another client's writes.
    """
    fs, opts = info.fstype, info.options
    where = "%s (%s)" % (info.mount_point, fs)
    if fs in ("nfs", "nfs4"):
        vers = next((o.split("=", 1)[1] for o in opts if o.startswith("vers=")), "")
        if fs == "nfs" and not vers.startswith("4"):
            raise MountRefusedError(
                "%s: NFS v%s locks have no lease; mount NFS v4" % (where, vers or "?")
            )
        if "nolock" in opts:
            raise MountRefusedError("%s: mounted with nolock" % where)
        local = [o for o in opts if o.startswith("local_lock=")]
        if local and local[0] != "local_lock=none":
            raise MountRefusedError("%s: %s makes locks host-local" % (where, local[0]))
        return []
    if fs == "lustre" and "flock" not in opts:
        raise MountRefusedError("%s: Lustre needs the flock mount option" % where)
    if fs == "fuse.juicefs":
        raise MountRefusedError(
            "%s: JuiceFS is close-to-open: an open fd does not see another "
            "client's overwrite, and posix_dfs readers keep peer files open, "
            "so readers would not see a peer's updates; unsupported" % where
        )
    if fs == "beegfs":
        flags = _beegfs_flags(info, beegfs_proc)
        if flags["tuneUseGlobalFileLocks"] is False:
            raise MountRefusedError(
                "%s: tuneUseGlobalFileLocks is off, so fcntl locks are "
                "node-local and two servers could own one pool; set "
                "tuneUseGlobalFileLocks = true in the client config" % where
            )
        if flags["tuneRemoteFSync"] is False:
            raise MountRefusedError(
                "%s: tuneRemoteFSync is off, so the log and super syncs do "
                "not reach the storage servers; set tuneRemoteFSync = true" % where
            )
        unknown = [k for k, v in flags.items() if v is None]
        if unknown:
            return [
                "%s: cannot read %s from %s/*/config; tuneUseGlobalFileLocks "
                "and tuneRemoteFSync must be true, or two servers can own one "
                "pool and syncs may stay on the client"
                % (where, " and ".join(unknown), beegfs_proc)
            ]
        return ["%s: not validated for posix_dfs" % where]
    if fs in ("gpfs", "lustre"):
        return ["%s: an intended target, not validated for posix_dfs" % where]
    if fs == "fuse.glusterfs":
        return [
            "%s: check the volume options strict-o-direct on, remote-dio disable "
            "and performance.{quick-read,io-cache,read-ahead,write-behind} off" % where
        ]
    if fs == "fuse.ceph-fuse":
        return ["%s: ceph-fuse locking and O_DIRECT are unverified" % where]
    if fs in LOCAL_FSTYPES or fs == "ceph":
        return []
    if fs.startswith("fuse."):
        return [
            "%s: FUSE filesystem type is unverified for posix_dfs. fcntl locks "
            "are node-local unless the daemon implements them, and object-store "
            "FUSE clients are often close-to-open; posix_dfs needs cluster-wide "
            "locks and an fd held open by one client that sees another "
            "client's synced O_DIRECT writes" % where
        ]
    return ["%s: filesystem type is unverified for posix_dfs" % where]


def open_file(path: str, flags: int, direct: bool) -> int:
    """Open ``path`` with O_DIRECT when ``direct``; mode 0644 for new files."""
    return os.open(path, flags | (O_DIRECT if direct else 0), 0o644)


def probe_direct(fd: int, offset: int) -> None:
    """Write and read back one aligned block; EINVAL means no O_DIRECT."""
    buf = aligned_buffer(BLOCK)
    buf[:8] = b"DFSPROBE"
    pwrite_full(fd, [buf], offset, BLOCK)
    back = aligned_buffer(BLOCK)
    if os.preadv(fd, [back], offset) != BLOCK or back[:8] != b"DFSPROBE":
        raise OSError(errno.EIO, "O_DIRECT probe read back wrong bytes")
