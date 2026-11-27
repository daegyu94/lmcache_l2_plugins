# SPDX-License-Identifier: Apache-2.0
"""On-disk encoding, checksums and the startup mount checks."""

# Standard
from dataclasses import replace
from types import SimpleNamespace
import os
import struct
import zlib

# Third Party
import pytest
import torch

# First Party
from lmcache_l2_plugins.posix_dfs import format as fmt
from lmcache_l2_plugins.posix_dfs.format import BLOCK, Entry, MountRefusedError

ENTRY = Entry(
    gen=3 << 32 | 9,
    ns_gen=0,
    length=12345,
    fmt_fp=0xABCDEF,
    crc=0x1234,
    file=1,
    off=8 * BLOCK,
    alloc=5 * BLOCK,
)
KH = fmt.key_hash("m@0@0@00")


def test_crc_matches_zlib_including_seeds():
    data = bytes(range(256)) * 300
    for seed in (0, 1, 0xDEADBEEF):
        assert fmt.crc32(data, seed) == zlib.crc32(data, seed)
    assert fmt.crc32(data[100:], fmt.crc32(data[:100])) == zlib.crc32(data)


def test_seed_binds_payload_to_gen_and_key():
    seeds = {
        fmt.payload_seed(1, KH),
        fmt.payload_seed(2, KH),
        fmt.payload_seed(1, fmt.key_hash("other")),
    }
    assert len(seeds) == 3


def test_header_roundtrip_and_every_field_is_checked():
    block = fmt.encode_header(KH, ENTRY)
    assert len(block) == BLOCK
    assert fmt.header_matches(block, KH, ENTRY) is None
    assert fmt.header_matches(block, fmt.key_hash("x"), ENTRY) == "generation"
    for field in ("gen", "ns_gen", "length", "fmt_fp", "crc", "file", "off", "alloc"):
        bump = BLOCK if field in ("off", "alloc") else 1
        other = replace(ENTRY, **{field: getattr(ENTRY, field) + bump})
        assert fmt.header_matches(block, KH, other) == "generation", field


def test_torn_or_foreign_header_is_rejected():
    block = bytearray(fmt.encode_header(KH, ENTRY))
    block[100] ^= 1
    assert fmt.header_matches(block, KH, ENTRY) == "header"
    assert fmt.header_matches(bytes(BLOCK), KH, ENTRY) == "header"
    assert fmt.header_matches(fmt.seal(b"NOTMAGIC"), KH, ENTRY) == "header"


def test_unknown_version_or_extent_count_is_a_format_miss():
    block = bytearray(fmt.encode_header(KH, ENTRY))
    block[8] = fmt.FORMAT_VERSION + 1  # version u32 follows the magic
    assert (
        fmt.header_matches(fmt.seal(bytes(block[: BLOCK - 4])), KH, ENTRY) == "format"
    )


def test_log_blocks_roundtrip_and_stop_at_first_invalid_block():
    recs = [fmt.encode_put(KH, ENTRY, "m@0@0@%02x" % i) for i in range(200)]
    recs.append(fmt.encode_del(ENTRY.gen, KH))
    data = fmt.pack_blocks(recs, epoch=3, first_block=10)
    n = len(data) // BLOCK
    assert n > 1 and len(data) % BLOCK == 0
    parsed = []
    for i in range(n):
        got = fmt.parse_block(data[i * BLOCK : (i + 1) * BLOCK], 3, 10 + i)
        assert got is not None
        parsed += got
    assert parsed[0] == ("put", KH, ENTRY, "m@0@0@00")
    assert parsed[-1] == ("del", KH, ENTRY.gen)
    assert len(parsed) == 201
    # Wrong position, wrong epoch, torn and zero blocks are all "end of log".
    first = data[:BLOCK]
    assert fmt.parse_block(first, 3, 11) is None
    assert fmt.parse_block(first, 4, 10) is None
    assert fmt.parse_block(bytes(BLOCK), 3, 10) is None
    torn = bytearray(first)
    torn[2000] ^= 0xFF
    assert fmt.parse_block(torn, 3, 10) is None


def test_unknown_record_type_fails_closed():
    data = fmt.pack_blocks([b"\x09" + bytes(20)], epoch=1, first_block=0)
    with pytest.raises(ValueError):
        fmt.parse_block(data, 1, 0)


def test_unknown_skippable_record_is_skipped():
    """A reader skips a skippable type it does not know and still applies the
    PUT and DEL after it, in the same block and in the next one."""
    skip = struct.pack("<BH", 0xA7, 5) + b"hello"
    empty = struct.pack("<BH", 0xFF, 0)
    put = fmt.encode_put(KH, ENTRY, "m@0@0@00")
    recs = [skip, put, empty, fmt.encode_del(ENTRY.gen, KH)]
    data = fmt.pack_blocks(recs, epoch=1, first_block=0)
    assert fmt.parse_block(data, 1, 0) == [
        ("put", KH, ENTRY, "m@0@0@00"),
        ("del", KH, ENTRY.gen),
    ]


@pytest.mark.parametrize("kind", [0x04, 0x7F])
def test_unknown_non_skippable_record_fails_closed(kind):
    """Below 0x80 an unknown type is not skipped, even when it looks like a
    skippable record with a valid length."""
    rec = struct.pack("<BH", kind, 0)
    data = fmt.pack_blocks([rec, fmt.encode_del(5, KH)], epoch=1, first_block=0)
    with pytest.raises(ValueError):
        fmt.parse_block(data, 1, 0)


@pytest.mark.parametrize("follow", [[], [fmt.encode_del(5, KH)]])
def test_skippable_record_overrunning_its_block_fails_closed(follow):
    rec = struct.pack("<BH", 0x80, 4000) + bytes(10)  # claims 4000, has 10
    data = fmt.pack_blocks([rec, *follow], epoch=1, first_block=0)
    with pytest.raises(ValueError):
        fmt.parse_block(data, 1, 0)


def test_reserved_slab_record_is_skipped():
    slab = bytes([fmt.REC_SLAB, 0, 0, 0, 0, 0, 1])
    data = fmt.pack_blocks([slab, fmt.encode_del(5, KH)], epoch=1, first_block=0)
    assert fmt.parse_block(data, 1, 0) == [("del", KH, 5)]


def test_super_newest_valid_copy_wins(tmp_path):
    path = str(tmp_path / "super")
    fd = os.open(path, os.O_RDWR | os.O_CREAT)
    try:
        sb = fmt.Super(4096, 1 << 20, 2, 5, 77, 10, 0, 1000, False, "log.5.0")
        fmt.write_super(fd, sb)
        newer = fmt.Super(4096, 1 << 20, 2, 5, 77, 11, 1, 1000, False, "log.5.1")
        fmt.write_super(fd, newer)
        assert fmt.read_super(fd) == newer
        # Tear the newer copy: the older one, still complete, is used.
        os.pwrite(fd, b"\xff" * 64, (newer.seq % 2) * BLOCK + 100)
        assert fmt.read_super(fd) == sb
    finally:
        os.close(fd)


def _meta(shapes, dtypes, fmt_value=1):
    return SimpleNamespace(
        shape=shapes[0],
        dtype=dtypes[0],
        shapes=shapes,
        dtypes=dtypes,
        fmt=SimpleNamespace(value=fmt_value),
    )


def test_fmt_fingerprint_separates_layouts_of_equal_length():
    a = _meta([torch.Size([2, 16, 8])], [torch.float16])
    b = _meta([torch.Size([2, 8, 16])], [torch.float16])
    c = _meta([torch.Size([2, 16, 8])], [torch.bfloat16])
    d = _meta([torch.Size([2, 16, 8])], [torch.float16], fmt_value=2)
    fps = {fmt.fmt_fingerprint(m) for m in (a, b, c, d)}
    assert len(fps) == 4
    assert fmt.fmt_fingerprint(a) == fmt.fmt_fingerprint(
        _meta([torch.Size([2, 16, 8])], [torch.float16])
    )


MOUNTINFO = """\
22 1 8:2 / / rw,relatime shared:1 - ext4 /dev/sda2 rw
30 22 0:40 / /mnt/my\\040nfs rw shared:2 - nfs4 srv:/x rw,vers=4.2,local_lock=none
31 22 0:41 / /mnt/v3 rw - nfs srv:/y rw,vers=3
38 22 0:48 / /mnt/novers rw - nfs srv:/y rw
32 22 0:42 / /mnt/nolock rw - nfs4 srv:/z rw,vers=4.1,nolock
33 22 0:43 / /mnt/ll rw - nfs4 srv:/z rw,vers=4.1,local_lock=posix
34 22 0:44 / /mnt/lustre rw - lustre mgs@tcp:/fs rw,localflock
35 22 0:45 / /mnt/lustre2 rw - lustre mgs@tcp:/fs rw,flock
36 22 0:46 / /mnt/gluster rw - fuse.glusterfs srv:/v rw
37 22 0:47 / /mnt/weird rw - zfs pool/x rw
39 22 0:49 / /mnt/jfs rw - fuse.juicefs JuiceFS:lmc rw,user_id=0
40 22 0:50 / /mnt/sshfs rw - fuse.sshfs host:/x rw
41 22 0:51 / /mnt/beegfs rw - beegfs beegfs_nodev rw,cfgFile=/etc/beegfs/a.conf
42 22 0:52 / /mnt/beegfs2 rw - beegfs beegfs_nodev rw
43 22 0:53 / /mnt/ceph rw - ceph 10.0.0.1:6789:/ rw,name=admin
"""


@pytest.mark.parametrize(
    "path, fstype",
    [
        ("/data/x", "ext4"),
        ("/mnt/my nfs/ns", "nfs4"),
        ("/mnt/ceph/ns", "ceph"),
    ],
)
def test_accepted_mounts_use_the_longest_prefix(path, fstype):
    info = fmt.find_mount(path, MOUNTINFO)
    assert info.fstype == fstype
    assert fmt.check_mount(info) == []


@pytest.mark.parametrize(
    "path",
    [
        "/mnt/v3/ns",
        "/mnt/novers/ns",
        "/mnt/nolock/ns",
        "/mnt/ll/ns",
        "/mnt/lustre/ns",
        "/mnt/jfs/ns",
    ],
)
def test_mounts_without_cluster_wide_locks_are_refused(path):
    with pytest.raises(MountRefusedError):
        fmt.check_mount(fmt.find_mount(path, MOUNTINFO))


def test_unverified_mounts_warn():
    warn = fmt.check_mount(fmt.find_mount("/mnt/gluster/ns", MOUNTINFO))
    assert "strict-o-direct" in warn[0]
    assert "unverified" in fmt.check_mount(fmt.find_mount("/mnt/weird/a", MOUNTINFO))[0]
    lustre = fmt.check_mount(fmt.find_mount("/mnt/lustre2/ns", MOUNTINFO))
    assert "not validated" in lustre[0]
    sshfs = fmt.check_mount(fmt.find_mount("/mnt/sshfs/ns", MOUNTINFO))
    assert "node-local unless the daemon implements them" in sshfs[0]


def test_juicefs_refusal_names_the_reason():
    with pytest.raises(MountRefusedError, match="close-to-open"):
        fmt.check_mount(fmt.find_mount("/mnt/jfs/ns", MOUNTINFO))


def _beegfs_sessions(tmp_path, *sessions) -> str:
    """Write ``(cfgFile, tuneUseGlobalFileLocks[, tuneRemoteFSync])`` client
    configs as the BeeGFS client module prints them under
    /proc/fs/beegfs/<session>/config (``None`` leaves a key out)."""
    for i, (cfg, locks, *rest) in enumerate(sessions):
        fsync = rest[0] if rest else 1
        d = tmp_path / ("6A2B-5F3C%d-node" % i)
        d.mkdir()
        lines = ["cfgFile = %s" % cfg, "logLevel = 3", "connClientPort = 8004"]
        if fsync is not None:
            lines.append("tuneRemoteFSync = %d" % fsync)
        if locks is not None:
            lines.append("tuneUseGlobalFileLocks = %d" % locks)
        lines.append("tuneRefreshOnGetAttr = 0")
        (d / "config").write_text("\n".join(lines) + "\n")
    return str(tmp_path)


A_CONF, B_CONF = "/etc/beegfs/a.conf", "/etc/beegfs/b.conf"


@pytest.mark.parametrize(
    "path, sessions, outcome",
    [
        ("/mnt/beegfs/ns", [(A_CONF, 0)], "refused"),
        ("/mnt/beegfs/ns", [(A_CONF, 1)], "accepted"),
        ("/mnt/beegfs/ns", [(A_CONF, 1, 0)], "refused"),  # fsync stays local
        # The mount's cfgFile picks its own session among several.
        ("/mnt/beegfs/ns", [(A_CONF, 1), (B_CONF, 0)], "accepted"),
        ("/mnt/beegfs/ns", [(A_CONF, 0), (B_CONF, 1)], "refused"),
        # No session has the mount's cfgFile (a symlinked path): all count.
        ("/mnt/beegfs/ns", [(B_CONF, 0)], "refused"),
        ("/mnt/beegfs/ns", [(B_CONF, 1)], "accepted"),
        # Without a cfgFile option every session counts; they must agree.
        ("/mnt/beegfs2/ns", [(A_CONF, 1), (B_CONF, 1)], "accepted"),
        ("/mnt/beegfs2/ns", [(A_CONF, 0), (B_CONF, 0)], "refused"),
        ("/mnt/beegfs2/ns", [(A_CONF, 1), (B_CONF, 0)], "unknown"),
        ("/mnt/beegfs2/ns", [(A_CONF, 1), (B_CONF, None)], "unknown"),
        ("/mnt/beegfs/ns", [(A_CONF, None)], "unknown"),
        ("/mnt/beegfs/ns", [(A_CONF, 1, None)], "unknown"),
        ("/mnt/beegfs/ns", [], "unknown"),
    ],
)
def test_beegfs_needs_global_locks_and_remote_fsync(tmp_path, path, sessions, outcome):
    info = fmt.find_mount(path, MOUNTINFO)
    proc = _beegfs_sessions(tmp_path, *sessions)
    if outcome == "refused":
        with pytest.raises(
            MountRefusedError, match="tuneUseGlobalFileLocks|tuneRemoteFSync"
        ):
            fmt.check_mount(info, beegfs_proc=proc)
        return
    (warn,) = fmt.check_mount(info, beegfs_proc=proc)
    if outcome == "accepted":
        assert "not validated" in warn
    else:
        assert "cannot read" in warn


def test_beegfs_without_its_proc_directory_warns(tmp_path):
    info = fmt.find_mount("/mnt/beegfs/ns", MOUNTINFO)
    (warn,) = fmt.check_mount(info, beegfs_proc=str(tmp_path / "absent"))
    assert "cannot read tuneUseGlobalFileLocks and tuneRemoteFSync" in warn
