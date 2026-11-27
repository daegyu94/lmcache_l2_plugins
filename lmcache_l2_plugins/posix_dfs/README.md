# posix_dfs

A persistent L2 tier on a POSIX distributed filesystem you already run (NFS 4.x,
GlusterFS and CephFS with the kernel client are tested; GPFS and Lustre are
intended targets, not validated). Every LMCache MP server owns one pool in a shared
namespace directory and is that pool's only writer. Every object is validated
on load (exact length, layout fingerprint, header and whole-object CRC), so a
race, a torn write or a zombie owner's late write becomes a miss, never wrong
bytes. No core changes and no RPCs between servers; the plugin is pure Python.

Status: experimental. Functional and correctness tests only, all on one host:
local filesystems (ext4, tmpfs), NFS v4.1 and v4.2 (knfsd), GlusterFS and
CephFS (kernel client, MicroCeph 19.2.3) with four clients in separate network
namespaces, and a pNFS flexfiles smoke test (knfsd; it stalls with concurrent writers and
fails closed). No multi-host, production or performance verification.
Maintainer: daegyu94 (GitHub). LMCache: `>=0.5.7`.

The design (format, ordering, fencing, invariants) is in
[docs/design/posix_dfs/shared-l2.md](https://github.com/LMCache/lmcache_l2_plugins/blob/main/docs/design/posix_dfs/shared-l2.md).

## Install

```bash
pip install "lmcache-l2-plugins[posix_dfs]"
```

This pulls `numpy` and `isal` (hardware crc32, about 4.5x faster than
`zlib.crc32`; the plugin falls back to `zlib` with identical values when `isal`
is missing).

## Configure

```bash
lmcache server ... --l2-adapter '{
  "type": "plugin",
  "module_path": "lmcache_l2_plugins.posix_dfs",
  "class_name": "PosixDfsL2Adapter",
  "shared": true,
  "eviction": {"eviction_policy": "LRU", "trigger_watermark": 0.8},
  "adapter_params": {
    "root": "/mnt/dfs/lmcache-l2",
    "pool_id": "server-0",
    "capacity_gb": 512
  }
}'
```

| field | default | meaning |
|---|---|---|
| `root` | required | namespace directory; the same path on every server |
| `pool_id` | required | this server's pool, unique and stable across restarts (no hostname default: pod hostnames change) |
| `capacity_gb` | required | pool capacity, rounded down to whole slabs; files are sparse |
| `slab_mb` | 1024 | slab size; an object is at most a quarter slab |
| `nfiles` | 8 | data files per pool, for per-file write limits and read fan-out |
| `align_kb` | 4 | extent alignment in KiB: a multiple of 4 that divides `slab_mb` x 1024. A stripe- or block-sized value keeps objects out of each other's stripes, at the cost of padding (a 32 MiB object takes 36 MiB at 4 MiB); not measured. Fixed when the pool is created (another value later fails with `PoolMismatchError`) |
| `grace_s` | 5 | quarantine before a freed extent is reused |
| `lease_s` | 90 | the filesystem's lock lease (knfsd: 90 s); keep `lease_s / 2` at most the time the filesystem takes to drop a dead client's lock (NFS server lease, GlusterFS `network.ping-timeout`), so an owner stops writing before its pool can be taken over |
| `num_workers` | 4 | I/O threads |

Operator settings:

- `shared: true` goes on the outer plugin entry when several servers mount
  `root`; it makes the adapter report `(STORAGE, REMOTE)`.
- Use the per-server L2 eviction controller (`eviction` above). The
  coordinator's fleet eviction sends each delete batch to one random server,
  and a server ignores deletes for pools it does not own, so a key reaches its
  owner only by chance (about 1 in N per pass).
- One shared plugin per fleet: every plugin reports the backend name
  `"plugin"`, so the coordinator would merge placements of two shared plugins.
- NFS exports must be `sync`.
- The L1 alignment (`--l1-align-bytes`, default 4096) must be at least 4096,
  because data is read and written with O_DIRECT.

## Filesystem requirements

Two things are required and not checked beyond the mount type:

1. **fcntl locks must be cluster-wide**, and a dead client's lock must
   expire (a lease). A node-local lock lets two servers own one pool, which
   loses objects and weakens the wrong-byte guarantee to a bare CRC check
   (design §7.4).
2. **Data writes may become visible late; log and `super` writes may
   not.** A peer may see a new key, or its data, late (on a client that
   buffers writes, only after writeback), and validation turns every
   not-yet-visible or stale data read into a miss; wrong bytes would need a
   2^-32 CRC collision (on a client that buffers O_DIRECT writes, every
   early read of a new object is such a trial). Data must eventually become
   visible through an fd that stays open. Once a manifest append or `super`
   write returns (synced, where the plugin syncs), every client must see it
   at once, also through an fd it already holds open, or a refresh can miss
   a delete and still count as fresh. Nobody may access pool files with
   buffered I/O.

Checked at start from `/proc/self/mountinfo`:

- refused: NFS v2/v3, NFS `nolock`, NFS `local_lock` other than `none`,
  Lustre without `flock`, BeeGFS with `tuneUseGlobalFileLocks = false` (the
  BeeGFS default; set it to `true` in the client config) or
  `tuneRemoteFSync = false` (both read back from `/proc/fs/beegfs/*/config`),
  and JuiceFS (close-to-open: an fd held open did not see another client's
  overwrite, so readers would not see a peer's updates; unsupported);
- warned: GlusterFS (set `performance.strict-o-direct on`,
  `network.remote-dio disable`, and the quick-read, io-cache, read-ahead and
  write-behind translators off; the plugin cannot check them from the
  client). All are required: with the defaults a reader-side cache may
  serve a stale `super` or manifest block, hiding a delete from a reader
  that counts as fresh, and write-behind may land an object's header
  before its payload (design §4.1); they also make data visible at once
  instead of within about 9 ms, so fewer misses), ceph-fuse, BeeGFS (not validated; a loud
  warning instead of the check when the client config cannot be read),
  other FUSE types (fcntl locks are node-local unless the FUSE daemon
  implements them), and any unknown type;
- O_DIRECT must work; buffered I/O is used only on tmpfs and ramfs;
- on GPFS and CephFS, a log line when the data files' `st_blksize` (block or
  object size) exceeds `align_kb`.

BeeGFS has no lock lease: a dead client's locks are released only when the
servers drop that client, so keep `lease_s / 2` below that time; an unclean
takeover waits for it.

On every filesystem except NFS v4, kernel CephFS and local filesystems, a
returned write can sit in a client or server cache, so the plugin syncs each
manifest append before publishing it (`report_status()["log_sync"]`): a lost
append would hide later deletes. Data is never synced: a peer that reads
an object before its data is visible gets a miss, and if the owner's client
crashes before writeback, the object's entry is dropped on its first load.

A second owner of the same `pool_id` fails with `PoolBusyError`; a pool created
with another geometry fails with `PoolMismatchError` (it is never reformatted).

### Directory layout on parallel filesystems (not validated)

A file's striping is fixed when it is created, so create
`<root>/pools/<pool_id>/` and set a directory default on it once, before the pool's first start (or on `<root>/pools`
for every pool), and consider setting `align_kb` to the stripe size (see the
table above for its cost):

- Lustre: `lfs setstripe -c 4 -S 4M <dir>` with no Data-on-MDT component
  (the data and log files are large and overwritten in place).
- CephFS: `setfattr -n ceph.dir.layout.pool -v <replicated pool> <dir>`; an
  erasure-coded pool turns partial overwrites into read-modify-writes.
- GlusterFS: `gluster volume set <vol> features.shard on`, so a data file is
  spread over bricks instead of living on one.

None of these was run on a real cluster.

## Sizing

- **Grace headroom.** Keep `(1 - trigger_watermark) x capacity >= store
  bandwidth x (grace_s + 1 s)`. After an unclean restart all free space is
  quarantined for `grace_s + lease_s` (95 s by default), so stores fail for
  that long.
- **Cold-start replay** reads at most `max(1024, 4 x live blocks)` manifest
  blocks (about 100 bytes plus the key per object).

## Limitations

- Each owner's LRU sees only its own loads; a key can be stored by several
  servers, and there is no store-time dedup.
- The CRC is not a MAC: anyone who can write `root` can inject KV. Use one
  namespace per tenant.
- Use one model layout and one serde config per namespace. Validation proves
  a load returns the bytes the owner stored for that key with the same L1
  layout; under a serde wrapper the adapter sees only the serialized buffer,
  so two serde settings of equal size (fp8 `e4m3fn` vs `e5m2`) are not told
  apart.
- Data files are sparse: keep the sum of every pool's `capacity_gb` within
  the filesystem's free space and quota. A full filesystem fails stores; the
  manifest log is written out when created, so its appends do not need new
  space (except on copy-on-write or deduplicating storage, where a failed
  append fences the pool).
- On NFS v4, kernel CephFS and local filesystems nothing on the store path
  is synced; elsewhere manifest appends and the data they publish are. A
  power loss of the host or of the storage can lose recently stored objects;
  they come back as misses, never as wrong bytes. A clean `close()` syncs
  data and manifest first.
- `clear()` is not implemented yet.
- Lustre and GPFS may see lock traffic proportional to readers x reuse rate
  (unverified).

## Vendored code

`extent_allocator.py` is a byte-identical copy of LMCache's
`lmcache/v1/distributed/l2_adapters/raw_block/extent_allocator.py` at PR #6955
head `9def7126e`; a test pins its sha256. It is replaced by an import once the
minimum supported LMCache ships it.

## Tests

```bash
pytest tests/posix_dfs
```

The unit tests need no services; they use a temporary directory (tmpfs when
available) and spawn short-lived child processes for crash tests.
