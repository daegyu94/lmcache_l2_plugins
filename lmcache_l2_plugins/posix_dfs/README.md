# posix_dfs

A persistent L2 tier on a POSIX distributed filesystem you already run (tested
on one host: NFS 4.2 and GlusterFS with this PR series; CephFS with the
kernel client and NFS 4.1 at an earlier revision of the series; GPFS and
Lustre are intended targets, not validated). Every LMCache MP server owns one
pool in a shared namespace directory and is that pool's only writer. Every
object is validated on load (exact length, layout fingerprint, header and
whole-object CRC), so a race, a torn write or a zombie owner's late write
becomes a miss, never wrong bytes (barring a 2^-32 CRC match). No core changes
and no RPCs between servers; the plugin is pure Python.

Status: experimental. Functional and correctness tests only, all on one host
with four clients in separate network namespaces: local filesystems (ext4,
tmpfs) in CI; NFS v4.2 (knfsd) and GlusterFS 11.1 with this PR series;
CephFS (kernel client, MicroCeph 19.2.3), NFS v4.1 and a pNFS flexfiles smoke
test (knfsd; it stalls with concurrent writers and fails closed) at an earlier
revision of the series. No multi-host, production or performance verification.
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
| `lease_s` | 90 | owner lease: an owner without a successful heartbeat for `lease_s / 2` stops writing for good, and a new owner after an unclean stop waits that long before it replays; independent of the filesystem's lock timeouts. Use one value per pool; lower it only after a clean stop. Start refuses `lease_s / 60 >= 0.9 x grace_s` (super re-reads must stay inside the freshness window) |
| `refresh_ms` | 200 | period of the peer refresh tick |
| `num_workers` | 4 | I/O threads |

After an unclean stop the next owner of that pool is unavailable (lookups
miss, stores fail) for about `lease_s / 2 + 1.5 s` (46.5 s by default), then
stores fail for `grace_s` more; a clean stop does not wait.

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
   visible through an fd that stays open. Manifest and `super` writes,
   once their `fdatasync` returns, must be visible through every other
   client's already-open fds within δ = 0.1 x `grace_s` (bounded staleness
   with T <= δ), or a refresh can miss a delete and still count as fresh.
   Nobody may access pool files with buffered I/O from another host.

Checked at start from `/proc/self/mountinfo`:

- refused: NFS v2/v3, NFS `nolock`, NFS `local_lock=posix` or `all`,
  Lustre without `flock`, and JuiceFS. JuiceFS does not meet the held-fd
  contract (close-to-open: an fd held open did not see another client's
  overwrite, so readers would not see a peer's updates); the name check is
  the one remaining filesystem-name guard, to be replaced by a runtime
  contract check, and a revalidate mode is future work. One client cannot
  detect cross-client staleness by itself;
- every other mount is accepted without a warning, so meeting the
  requirements above is the operator's job (per filesystem below);
- O_DIRECT is required on every filesystem: if it fails with EINVAL, start
  fails with `MountRefusedError` (buffered I/O is not coherent across
  clients). tmpfs supports O_DIRECT from Linux 6.6.

GlusterFS: set `performance.strict-o-direct on`, `network.remote-dio
disable`, and the quick-read, io-cache, read-ahead and write-behind
translators off; the plugin cannot check them from the client. All are
required: with the defaults a reader-side cache may serve a stale `super`
or manifest block, hiding a delete from a reader that counts as fresh, and
write-behind may land an object's header before its payload (design §4.1);
they also make data visible at once instead of within about 9 ms, so fewer
misses.

ceph-fuse, GPFS, Lustre and other FUSE types are not validated. A FUSE
daemon's fcntl locks are node-local unless it implements them, and
object-store FUSE clients are often close-to-open (only JuiceFS was
measured, so only it is refused).

BeeGFS (not validated, not checked at start): the client config needs
`tuneUseGlobalFileLocks = true` (the default `false` makes fcntl locks
node-local, so two servers could own one pool) and `tuneRemoteFSync = true`
(otherwise the log and `super` syncs stay on the client). BeeGFS has no lock
lease: a dead client's locks are released only when the servers drop that
client, so an unclean takeover waits for that.

A returned write can sit in a client or server cache, so the plugin syncs
every manifest append before publishing it, on every filesystem: a lost
append would hide later deletes. On NFS 4.2 and GlusterFS this cost no
measurable store throughput (one host); on a local NVMe ext4 it cost 34 to
54 % (16 and 4 MiB objects). On a node-local disk every log append pays a
journal commit, and LMCache's `fs_native` L2 adapter is the better choice
there. Data is never synced: a peer that reads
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

## How servers share

Each server registers its pool in `<root>/registry` and tails every other
pool's manifest log (at most 16 peers per tick, at most 32 peers indexed). A
key found only in a peer pool is a lookup hint; the load reads the peer's file
directly and validates it. A peer read is accepted only
if it finished within `0.9 x grace_s` of the start of that peer's last complete
refresh, so a reader that falls behind (GC, SIGSTOP, a hung mount) gets misses,
never reused bytes. Peer objects are not counted in this server's usage and
are never deleted by it.

Each server indexes at most 32 peers, and slots go to live pools. A pool id
stays registered after its server is gone (registry blocks are never
removed), and a gone pool keeps its slot, still serving its objects, until a
pool that is alive needs one: once this reader has seen a peer's `super`
unchanged for 10 minutes, a pool that is not indexed but whose `super` keeps
changing takes its slot. A pool that comes back (restart, takeover) is
indexed again once a slot frees up. With more than 32 live pools, 32 are
indexed and the rest wait (`peers_not_indexed` counts every pool without a
slot, `peers_not_indexed_live` those seen alive); shard namespaces beyond
that. Nothing is deleted: data files of gone pools stay until orphan reclaim
(PR 6). Prefer stable pool ids to per-pod ones: each id ever used costs 4 KiB
of registry, read once per server, and delete requests (PR 5) will address
at most 65,536 ids per namespace.

A peer whose refresh hits an unexpected error (a malformed block, an unknown
format version, any non-I/O exception) is listed in `peers_failed` and its keys
are misses until this server restarts, or until the peer, unchanged for 10
minutes, gives its slot to a waiting live pool and is indexed afresh when it
next wins one. I/O errors are retried on the next tick.
Each peer is refreshed on its own thread and the registry is read on
another, and every peer file and the registry are opened read-only: a peer
whose files hang (a partitioned owner, a hung mount) is counted in
`peers_refreshing` and fails closed alone, and a registry read that hangs
delays only the discovery of new pools. A load already reading such a peer blocks its I/O thread until
the filesystem returns. A peer load in flight for longer than `refresh_ms` counts
as stuck: once `num_workers // 2` loads are stuck on one peer (or
`num_workers - 1` over all peers) further loads from it miss as `busy`, so at
least one I/O thread stays free once a stall is older than `refresh_ms`. Loads
that start within `refresh_ms` of a stall are not capped and can take every
I/O thread (own stores and loads share them) until the filesystem returns. This needs `num_workers >= 2`; with one worker
a single stuck load blocks every task. Adapter `close()` gives running tasks
`lease_s / 2`, then raises if any is still stuck, and LMCache leaves L1 open;
process exit still waits for the stuck syscall (the I/O threads cannot be
interrupted). The caps bound how many loads are stuck.

On filesystems with per-client locks, tokens or caps (Lustre, GPFS, possibly
CephFS; none validated), a partitioned reader may hold read grants that an
owner's write must wait for until that client is evicted. If that takes longer
than `lease_s / 2`, the owner fences itself until restart, so one unreachable reader can stop
stores on every pool it was reading. Reads stay correct (they fail closed).

## Sizing

- **Grace headroom.** Keep `(1 - trigger_watermark) x capacity >= store
  bandwidth x (grace_s + 1 s)`. After a restart all free space is
  quarantined for `grace_s`, so stores fail for that long (after an unclean
  stop, from the end of the takeover wait).
- **Grace vs. polling.** `grace_s >= 2 x (ceil(peers / 16) x refresh_ms +
  p99 tick)`; the default 5 s covers 32 peers at 200 ms. A peer whose
  `grace_s` is too small for the reader is logged, and its hits fail closed.
- **Peer index memory** is about 200 bytes per peer object (dict entry, key and
  numpy row): `200 x sum over peers of (capacity / mean object size)`.
- **Read load** on the filesystem is about `N x (2 x min(N, 16) + 1)` small reads
  per `refresh_ms` for N servers; beyond 32 servers, use one namespace per
  model or rack.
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
  the filesystem's free space and quota. A full filesystem fails stores. The
  manifest log is written out when created, so appends to it need no new
  space, but each rotation writes a new log (64 MiB at least): on a full
  filesystem it fails and is retried 60 s later, and if the current log
  fills up first, the rotation inside the append fails and fences the pool.
  On copy-on-write or deduplicating storage even an append can need space,
  and a failed append fences the pool.
- Data is never synced on the store path. Only manifest appends, `super`
  writes, log rotation and a clean `close()` sync; a clean `close()` syncs data and manifest
  first. A power loss of the host or of the storage can lose recently stored
  objects; they come back as misses, never as wrong bytes.
- `clear()` is not implemented yet.
- Lustre and GPFS may see lock traffic proportional to readers x reuse rate
  (unverified).

## Allocator

`extent_allocator.py` was copied from LMCache's
`lmcache/v1/distributed/l2_adapters/raw_block/extent_allocator.py` at PR #6955
head `9def7126e`. The plugin owns this copy and does not wait for #6955; a test
pins its sha256 as provenance. Its placement-tag API (FDP placement
identifiers) is unused here and kept verbatim so the pin still matches.

## Tests

```bash
pytest tests/posix_dfs
```

The unit tests need no services; they use a temporary directory that
supports O_DIRECT (tmpfs on Linux 6.6 and later, else the pytest temporary
directory; without one they skip) and spawn short-lived child processes for
crash tests.

CI runs the unit tests and the single-server e2e on a local filesystem only.
No CI job runs on NFS, GlusterFS or CephFS, so filesystem-specific behaviour
(cluster-wide locks, cross-client visibility, partition and takeover) is
covered only by the multi-client matrix harness in
[`tools/posix_dfs_matrix/`](https://github.com/LMCache/lmcache_l2_plugins/tree/main/tools/posix_dfs_matrix), run by
hand and not in CI: it needs root and changes host state (network
namespaces, exports, loop images, mounts).
