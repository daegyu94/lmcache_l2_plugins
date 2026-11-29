# posix_dfs

A persistent L2 tier shared by every LMCache MP server, on a POSIX distributed
filesystem you already run. Each server owns one pool in a shared directory
and is its only writer; the other servers read it directly from the
filesystem. Every load is validated (length, layout fingerprint, header,
CRC), so a race, a torn write or a stale owner's late write becomes a miss,
never wrong bytes (barring a 2^-32 CRC match). Pure Python, no core changes,
no RPCs between servers.

Why not `fs_native` or `nixl_store` on the same DFS: in `fs_native` (and
`nixl_store_dynamic`) the directory is the index, so every store, load and
lookup is a filesystem metadata call, and other servers see a new key when
their metadata caches allow. `nixl_store`'s pool mode avoids per-key files but
is a single-process tier. posix_dfs keeps a preallocated pool and publishes its
index as a manifest that the other servers tail. Design §1.1 compares them and
§1.2 lists what this costs (polling, CRC, grace period); multi-node
performance is not measured.

| | |
| --- | --- |
| Status | experimental: correctness tests on one host with four clients; no multi-host or production use |
| Tested | NFS 4.2, GlusterFS 11.1, CephFS (kernel client) and Lustre 2.17 (ldiskfs, `flock`), all clients on one host |
| Maintainer | daegyu94 (GitHub) |
| LMCache | >= 0.5.7 |

It is meant for a filesystem that several servers mount; on a node-local disk
use LMCache's `fs_native` adapter.

The design (format, ordering, fencing, invariants) is in
[docs/design/posix_dfs/shared-l2.md](https://github.com/LMCache/lmcache_l2_plugins/blob/main/docs/design/posix_dfs/shared-l2.md).

## Install

```bash
pip install "lmcache-l2-plugins[posix_dfs]"
```

The extra pulls `numpy` and `isal` (hardware CRC; without it the plugin uses
`zlib`, which gives the same values, only slower).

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
| `root` | required | namespace directory, the same path on every server |
| `pool_id` | required | this server's pool: unique, and stable across restarts |
| `capacity_gb` | required | pool size; the files are sparse |
| `slab_mb` | 1024 | slab size; an object is at most a quarter slab |
| `nfiles` | 8 | data files per pool |
| `align_kb` | 4 | extent alignment; fixed when the pool is created |
| `grace_s` | 5 | quarantine before a freed extent is reused |
| `lease_s` | 90 | owner lease (see Failures below); must be below `54 x grace_s` |
| `refresh_ms` | 200 | how often each server reads the other pools' manifests |
| `num_workers` | 4 | I/O threads for this pool, and as many again for loads from other pools; at least 2 |

Also required:

- `shared: true` when several servers mount `root`.
- The per-server eviction controller (`eviction` above). The coordinator's
  fleet eviction sends a delete batch to one random server, and only a key's
  owner can delete it, so a delete reaches the owner only by chance.
- At most one shared plugin per fleet: the coordinator cannot tell two apart.
- `--l1-align-bytes` of at least 4096 (the default), because I/O uses O_DIRECT.

## Filesystem requirements

Correctness rests on this contract, not on filesystem names:

1. fcntl locks are cluster-wide, and a dead client's lock expires.
2. O_DIRECT works on the mount, and nobody opens pool files with buffered I/O.
   Start fails with `MountRefusedError` if O_DIRECT does not work.
3. Once `fdatasync` returns, manifest and `super` writes are visible through
   other clients' open fds within `0.1 x grace_s`. Otherwise a reader can miss
   a delete.
4. Data writes become visible eventually. Until then a read is a miss.

The plugin does not check filesystem names. Start fails if O_DIRECT or fcntl
locks do not work at all. One client cannot test 1 or 3 alone, so each server
tests them against the live pools it reads:

- A pool whose owner's lock this server cannot see fails closed (listed in
  `peers_failed`): its keys miss until that owner restarts.
- If an open fd here does not see a `super` or manifest write of another
  server within `0.1 x grace_s` of a fresh open seeing it, this server stops
  reading other pools and stops storing and serving its own
  (`contract_violation` in its status) until it restarts.

These checks do not see staleness that a fresh open shares. Before using a
mount, run the qualification check on two or more clients at the same time
(no root needed; each prints a JSON report and exits 0 on PASS):

```bash
python -m lmcache_l2_plugins.posix_dfs.qualify \
    --dir /mnt/dfs/lmcache-l2-qualify --node "$(hostname)" --nodes 2
```

It checks O_DIRECT, that each client sees the others' fcntl locks, and that
overwrites and appends shaped like a pool's become visible through held fds
within `0.1 x grace_s` (pass `--grace-s` if yours differs), measured by round
trips on one clock. A pass covers those clients under that load only; it does
not replace the requirements below that a client cannot test, such as the
GlusterFS volume options.

The lock lease, buffered access and requirement 4 are not checked; meeting
them is up to the operator:

- **NFS**: 4.x and a `sync` export. NFSv3 locks have no lease: the lock of
  a lost client can block the next owner of its pool with `PoolBusyError`
  until the lock is cleared.
- **Lustre**: mount with `flock` (`localflock` keeps locks on the client).
- **GlusterFS**: set `performance.strict-o-direct on`, `network.remote-dio
  disable`, and turn off quick-read, io-cache, read-ahead and write-behind.
  All of these are required, and the client cannot check them: with the
  defaults a reader may see a stale manifest, or an object's header before its
  payload.
- **Other filesystems**: not tested here; they work only if they meet the
  contract above (design §7.1, §10).

## How it works

- **Store**: the owner writes the object to a free extent with O_DIRECT, then
  appends a record to its manifest log and syncs it (one sync per group of
  stores). Data is never synced.
- **Read the other pools**: each server registers in `<root>/registry` and
  reads every other pool's new manifest records every `refresh_ms`. A key found
  in another pool is a lookup hint; the load reads that pool's file and
  validates it. A reader that falls behind by more than `0.9 x grace_s` (GC,
  SIGSTOP, a hung mount) gets misses.
- **Delete**: a freed extent waits `grace_s` before reuse, so readers that
  know the key drop it first.
- **Restart**: the pool is recovered from its manifest.
- Each server indexes at most 32 other pools, and live pools take the slots
  of pools that have not changed for 10 minutes. Beyond 32 servers, use one
  namespace per model or rack.

## Failures

- **Clean stop**: the next start does not wait.
- **Unclean stop** (kill -9, node loss): the next owner waits out the old
  lease, about `lease_s / 2 + 1.5 s` (46.5 s by default), before it replays.
  Lookups miss and stores fail meanwhile, and stores fail for `grace_s` more
  while the free space is quarantined. If the filesystem drops a dead
  client's lock only when it evicts that client, the open fails with
  `PoolBusyError` until then (Lustre: about 100 s with the default timeout).
- **Lost heartbeat**: an owner whose lease is not renewed for `lease_s / 2`
  stops writing until it restarts.
- **Hung pool or mount**: only the reads of that pool fail. Loads from other
  pools run on their own threads, so they never hold up this pool's stores and
  loads; loads stuck on one pool are capped, and further loads from it miss as
  `busy`. Adapter `close()` waits `lease_s / 2` for stuck tasks, then raises.
- **Filesystems with per-client lock grants** (not validated): an
  unreachable reader may hold grants long enough that an owner stops
  writing. Reads stay correct.
- **Power loss**: recently stored objects can be lost. They come back as
  misses.
- A second owner of the same `pool_id` fails with `PoolBusyError` (with
  locks that are not cluster-wide, both open it and fence as in design §7.4). A pool
  created with another geometry fails with `PoolMismatchError`; it is never
  reformatted.

## Sizing

- **Headroom**: keep `(1 - trigger_watermark) x capacity >= store bandwidth x
  (grace_s + 1 s)`.
- **Memory**: about 200 bytes per indexed object of the other pools.
- **Filesystem space**: the sum of all pools' `capacity_gb` must fit the free
  space and quota. A full filesystem fails stores, and if the manifest log
  then fills up, its rotation fails and the owner stops writing.

## Limitations

- No dedup across owners, and each owner's LRU sees only its own loads.
- The CRC is not a MAC: anyone who can write `root` can inject KV. Use one
  namespace per tenant.
- One model layout and one serde config per namespace (the layout
  fingerprint cannot see serde settings).
- `clear()` is not implemented yet.

## Tests

```bash
pytest tests/posix_dfs
```

The unit tests need no services. CI runs them and a single-server e2e on a
local filesystem only. Behaviour on a real DFS (cluster-wide locks,
cross-client visibility, partition and takeover) is covered by the
multi-client harness in
[`tools/posix_dfs_matrix/`](https://github.com/LMCache/lmcache_l2_plugins/tree/main/tools/posix_dfs_matrix),
run by hand: it needs root and changes host state.

`extent_allocator.py` is a copy of LMCache's raw_block allocator from
LMCache#6955 (`9def7126e`), owned by this plugin; a test pins its sha256.
