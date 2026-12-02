# manifest_fs

A persistent L2 tier shared by every LMCache MP server, on a POSIX distributed
filesystem you already run. Each server owns one pool in a shared directory
and is its only writer; the other servers read it directly from the
filesystem. Objects go into segment files that are never rewritten, and every
load is validated (length, layout fingerprint, and a CRC32 and XXH3-128 of the
payload bound to the object's identity), so a late, lost or foreign byte
becomes a miss, never wrong KV (barring a collision of both on accidental
damage). Objects carry no header, so payloads keep the alignment of the
filesystem's I/O units (RADOS objects, rsize).
`ManifestFsNativeL2Adapter` is a thin Python adapter over a Rust (PyO3)
connector, which owns segment I/O, manifest commits and rotation, recovery,
peer refresh and FIFO eviction. Servers share files directly.

Why not `fs_native` or `nixl_store` on the same DFS: in `fs_native` (and
`nixl_store_dynamic`) the directory is the index, so every store, load and
lookup is a filesystem metadata call, and other servers see a new key when
their metadata caches allow. `nixl_store`'s pool mode avoids per-key files but
is a single-process tier. manifest_fs publishes each pool's index as a manifest
that the other servers tail. Design §1.1 compares them and §1.2 lists what
this costs; multi-node performance is not measured.

| | |
| --- | --- |
| Status | experimental: correctness tests on one host with four clients; no multi-host or production use |
| Tested | NFS 4.2, GlusterFS 11.1, CephFS (kernel client) and Lustre 2.17 (ldiskfs, `flock`), all clients on one host |
| Maintainer | daegyu94 (GitHub) |
| LMCache | >= 0.5.7 |

It is meant for a filesystem that several servers mount; on a node-local disk
use LMCache's `fs_native` adapter. The design is in
[docs/design/manifest_fs/shared-l2.md](https://github.com/LMCache/lmcache_l2_plugins/blob/main/docs/design/manifest_fs/shared-l2.md).

## Install

```bash
pip install "lmcache-l2-plugins[manifest_fs]"
```

The Linux wheel includes the Rust connector. Building from source needs
Linux, Python 3.11 or later and Rust 1.85 or later; without Rust the build
skips the connector and only `ManifestFsL2Adapter` works.

`ManifestFsL2Adapter` is the pure Python implementation, using the extra's
`xxhash` and `isal`. Both adapters take the same config and read and write the
same version 2 pool files. Stop the owner before changing which adapter opens
its pool.

## Configure

```bash
lmcache server --transport grpc --supported-transfer-mode engine_driven \
  --l2-adapter '{
  "type": "plugin",
  "module_path": "lmcache_l2_plugins.manifest_fs",
  "class_name": "ManifestFsNativeL2Adapter",
  "shared": true,
  "adapter_params": {
    "root": "/mnt/dfs/lmcache-l2",
    "pool_id": "server-0",
    "capacity_gb": 512
  }
}'
```

| field | default | meaning |
|---|---|---|
| `root` | required | namespace directory, the same namespace on every server |
| `pool_id` | required | this server's pool: unique, and stable across restarts |
| `capacity_gb` | required | pool size; the oldest segment is dropped when a new one would exceed it |
| `refresh_ms` | 200 | interval for reading new manifest records from each known peer |
| `num_workers` | 4 | Maximum number of queued store batches combined in one manifest commit |
| `open_segments` | 16 | Segment files open for appends at once; objects go round-robin over them, so a pool's reads and writes spread over more files (and, where a filesystem places whole files or picks a replica per file, over more servers). The largest object is `capacity / (open_segments + 2) / 2` |
| `sync_log` | true | `fdatasync` each manifest append; off, a storage server crash or power loss can lose recently acknowledged stores (whole entries, never wrong bytes) |
| `miss_refresh_ms` | 20 | A lookup miss refreshes the other pools not refreshed within this time (at most once per peer per this time; 0: only every `refresh_ms`) |
| `io_threads` | 64 | Reads and writes of one batch in flight, with separate executors for writes, own reads and peer reads |
| `load_priority` | true | While object reads run, at most `io_threads / 8` (at least 2) object writes run at once: loads are on a request's critical path, stores are not |

- Set `shared: true` when several servers mount `root`.
- The pool evicts by itself; it needs no `eviction` config (LMCache's eviction
  controller is not used).
- At most one shared plugin per fleet: the coordinator cannot tell two apart.
- Rust stages transfers in 4 KiB-aligned buffers, so it needs no L1
  alignment; `close()` waits for running loads, which write into L1.

## Filesystem requirements

Wrong KV is ruled out by validation, whatever the filesystem does (design §5).
What the filesystem decides is how many hits you get:

1. O_DIRECT works on the mount (the connector probes it at startup), and nobody opens pool files with buffered I/O.
2. Writes become visible to other clients eventually; until then they miss.
3. fcntl locks that reach every client keep a pool to one owner. Without them
   a second owner of the same `pool_id` costs misses, never wrong bytes.

Settings that keep hits high:

- **NFS**: 4.x with a `sync` export.
- **GlusterFS**: `performance.strict-o-direct on`, `network.remote-dio
  disable`, and quick-read, io-cache, read-ahead and write-behind off, so
  readers do not see stale cached pages.
- **Lustre**: mount with `flock`.
- **Others**: anything with O_DIRECT; see design §9.

## How it works

- **Store**: the owner appends the object to one of `open_segments` open
  segment files with O_DIRECT, then appends a PUT record to its manifest log
  and syncs it (one sync per group of stores). Data is never synced.
- **Read the other pools**: each server lists `<root>/pools` and reads every
  other pool's new manifest records independently. The pools directory is
  listed every ten refresh intervals. A key
  found in another pool is a lookup hint; the load reads that pool's segment
  and validates it.
- **Evict**: when a store needs a new segment beyond `capacity_gb`, the
  owner drops its oldest segment first (FIFO; hits do not keep an object).
  Segment size is automatic (about capacity / 128).
- **Restart**: the pool is replayed from its manifest at once; the lock is
  taken without waiting (filesystem calls can still block on a hung mount).
- Each server indexes the first 32 other pools it finds in the namespace.
  Beyond 32 servers, use one namespace per model or rack.

## Failures

- **kill -9**: every acknowledged store is replayed on the next start, at
  once.
- **Node loss**: the same, once the filesystem releases the dead client's
  lock (the NFSv4 lease, a CephFS session timeout, a Lustre eviction); until
  then a start elsewhere fails to acquire ownership.
- **Power loss**: recently stored objects can be lost; they come back as
  misses (on a filesystem that loses even synced names, the whole pool).
- **Hung peer pool or mount**: only the reads of that pool fail. Loads stuck
  on one pool take at most `io_threads - 1` peer threads; further loads of
  it miss as `busy`. Two hung pools, or `io_threads` 1, can take every peer
  thread. Own stores and loads use separate executors. A hang of the own pool
  blocks its stores. Native `close()` waits for outstanding transfers to
  complete, so a hard mount can block shutdown.
- **Log write errors**: stores fail (`log_error` in the status) until a new
  manifest log can be started; reads go on.
- **Two owners of one pool** (locks that do not reach between clients): misses
  and wasted space, never wrong bytes. A second owner on a mount with working
  locks fails to acquire ownership.

## Sizing

- **Filesystem space**: the sum of all pools' `capacity_gb`, plus space for
  segments that were dropped while a lost client still had them open (until
  the filesystem evicts that client).
- **Memory**: about 170 bytes per indexed object of the other pools.

## Operations

- Pools are directories under `<root>/pools`. Remove the directory of a pool
  id that will not come back: its files and its index slot stay otherwise.
- After removing and recreating a pool directory under the same id, restart
  the readers (on NFS they notice by themselves).

## Limitations

- No dedup across owners, and each owner's eviction sees only its own loads.
- The checks are not a MAC: anyone who can write `root` can inject KV. Use one
  namespace per tenant.
- One model layout and one serde config per namespace (the layout
  fingerprint cannot see serde settings).
- `clear()` is not implemented. After a weight update under unchanged keys,
  use a new namespace (or a weight version in the cache key).

## Tests

```bash
pytest tests/manifest_fs
```

The unit tests need no services. CI runs them and an e2e with one and two
LMCache servers on a local filesystem. Behaviour on real DFS mounts
(cross-client hits, kill -9 and restart, store/drop races, partitions) was
checked by hand with a multi-client harness kept outside this PR (on a
separate branch of the contributor's fork);
the results are in the PR.
