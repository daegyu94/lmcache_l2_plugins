# posix_dfs: one shared, persistent L2 namespace on a POSIX distributed filesystem

Status: design for PR 0. PR 1 (format and allocator), PR 2 (owner pool),
PR 3 (adapter) and PR 4 (read-only peers) implement it. User-facing setup lives in the
[plugin README](https://github.com/LMCache/lmcache_l2_plugins/tree/main/lmcache_l2_plugins/posix_dfs/README.md).

## 0. Premise: objects are write-once and immutable

An L2 object is written once, read many times and deleted whole. It is never
trimmed, appended to or partly rewritten. Everything below depends on that:

| consequence | used in |
|---|---|
| Space is allocated and freed in whole extents; best fit works | §3 |
| A reader only has to detect that an object's bytes were reused. A grace quarantine plus header and whole-object CRC checks suffice: no seqlock, read locks or per-block versions | §5 |
| The CRC is computed once, at write time | §3.1 |
| Recovery is binary per object: valid or dropped, never repaired | §6 |
| A DEL is final while the owner runs; an extent is never revived in place. A power loss can lose a DEL and bring the key back after a restart (§4.1); it then loads its own bytes or misses, so nothing may rely on DEL durability (`clear()` uses `ns_gen`, I11) | §4, §6 |

A header-plus-trailer marker is not enough, because best-fit reuse does not
respect old extent boundaries: a new extent can overwrite only the middle of an
old one. Owners verify the CRC on their own reads too, because a zombie's late
write (§7.3), a power loss, or a client that buffers writes and lands the
header before the payload (§4.1) can leave a valid header over a bad payload.

## 1. Scope

- One namespace `root` on a POSIX DFS. Every LMCache MP server owns exactly one
  pool, is its only writer and reads every other pool. A race, torn write or
  zombie write becomes a miss, never wrong bytes (barring a 2^-32 CRC match,
  §4.1, §5.4).
- No RPCs between servers, no core changes, Python only. Dependencies: lmcache,
  numpy and optionally `isal` (hardware crc32; `zlib.crc32` gives identical
  values and is used when `isal` is absent).
- Not raw_block on a DFS file: raw_block is a single-host tier with no
  protocol for readers on other nodes, so it needs no writer fencing or
  per-read validation. The tailable manifest plus validated remote reads is
  what this plugin adds, so PR 1 to PR 3 are merged only together with PR 4.

### 1.1 Why a separate adapter

The existing file tiers that can sit on the same DFS are `fs_native` and the
NIXL store adapters. From their code (LMCache dev; `fs/connector.cpp`,
`fs_native_l2_adapter.py`, `nixl_store_l2_adapter.py`,
`nixl_store_agents/file_dynamic_nixl_store_agent.py`):

| | fs_native | nixl_store (pool mode) | nixl_store_dynamic | posix_dfs |
|---|---|---|---|---|
| Sharing between servers | any server reads any key: the path comes from the key | none: the index is in process memory and each start creates new files named `obj_<i>_<random>` | as fs_native | each server owns one pool and reads the others through their manifests |
| Index and metadata | the directory is the index: `stat` per exists, create + rename per store, open + close per load; another client sees a new key when its dentry and attribute caches allow | in-memory dict, no filesystem metadata calls after start; lost on restart | the directory is the index: `stat` per exists, tmp + rename per store, open and a NIXL file registration per object | in-memory index built by tailing each pool's append-only manifest; no filesystem metadata calls on store, load or lookup; survives restarts |
| I/O path | C++ worker threads; buffered by default, O_DIRECT optional | NIXL backend (POSIX, GDS, IBM_SCALE) on preallocated files; O_DIRECT optional | NIXL POSIX backend on a file per key | Python `preadv`/`pwritev` with O_DIRECT (required) on preallocated sparse files |
| Consistency | write-once files published by rename: a reader gets a whole file or nothing; no checksum needed | one process: no other readers to protect | as fs_native | extents are reused, so every read is validated (§5), reuse waits `grace_s`, and the owner is fenced by lock, lease and epoch (§7) |

The reason for a new adapter is structural:

- In `fs_native` and `nixl_store_dynamic` the namespace is the index. Every
  store, load and exists is a filesystem metadata call, and cross-client
  visibility of a new key follows the client's metadata caches. Changing that
  needs a second on-disk format inside them, with its own index,
  single-writer fencing, grace before reuse and validated reads: in effect a
  second adapter behind one name. As a plugin it needs no core change and
  leaves their write-once format, which needs no validation or grace,
  untouched.
- `nixl_store`'s pool mode already avoids per-key files, but it is a
  single-process tier by design. Sharing it needs a published index, validated
  reads over reused space, owner fencing and recovery: that is this plugin, and
  building it into `nixl_store` would also tie a POSIX DFS tier to NIXL.

Whether this is faster on a multi-node DFS is not shown: the measurements so
far are single-host (§11).

### 1.2 What it costs

| cost | when | size |
|---|---|---|
| Manifest polling | every `refresh_ms`, whether or not keys change | about `N x (2 x min(N, 16) + 1)` small reads per `refresh_ms` over a fleet of N servers (§8) |
| CRC | every store and load, whole object | client CPU per GiB was 1.3 to 2.0 times `fs_native`'s on NFS 4.2 and 1.4 to 2.9 times on GlusterFS (one host, LMCache/lmcache_l2_plugins#9). On NFS 4.2 the CRC (`isal`, about 36 GiB/s per core on aarch64) is 83 to 90 % of the difference at 16 MiB objects and 64 to 73 % at 4 MiB; with it removed for the measurement, the rest of the Python path is within 0.002 to 0.017 s/GiB of `fs_native` |
| Grace period | a freed extent waits `grace_s`; after a restart all free space does | headroom `(1 - watermark) x capacity >= bandwidth x (grace_s + 1 s)`; stores fail for `grace_s` after a restart |
| Takeover wait | after an unclean stop | about `lease_s / 2 + 1.5 s` with lookups missing (46.5 s by default, §7.3) |
| Synced manifest | one `fdatasync` per group commit | within noise on NFS 4.2 and GlusterFS (one host) |
| Freshness | a peer hit needs a refresh within `0.9 x grace_s` | a stalled reader misses |
| Copies | one per owner, no dedup | §8.2 |

## 2. LMCache integration

- **`shared: true`** is set on the outer `type: plugin` entry; core passes it to
  `set_backend_identity(name, shared)`. The override sets the memory tags:
  `(STORAGE, REMOTE)` when shared, else `(STORAGE, LOCAL)`.
- Coordinator consequences, stated in the README: placements of the same key
  stored by two owners collapse into one; every plugin reports the backend name
  `"plugin"`, so one shared plugin per fleet; **coordinator fleet eviction
  reaches an owner only by chance** (a batch goes to one random server, a
  non-owner ignores the delete, about 1/N per pass; §8.1) and the per-server
  `L2EvictionController` is required.
- Each owner's LRU sees only its own loads (remote hits are invisible to it), the
  same key may be stored in N pools, and there is no store-time dedup. Both
  are follow-ups (§8.2). Under `shared` the coordinator keeps one placement
  per key, so the first delete event of any copy removes it while other
  copies live on, outside fleet quotas.

| interface | own keys | peer keys |
|---|---|---|
| `submit_store_task` | §4; an object over `slab_bytes / 4` fails the task | n/a |
| `submit_lookup_and_lock_task` | hit pins the key | hit is a hint, no pin, only while the peer is fresh |
| `submit_unlock` | drop the pin | no-op |
| `submit_load_task` | validated read (§5) | validated read plus freshness (§5.3) |
| `delete` | skip pinned keys, append DEL, quarantine | ignored, no event (PR 5: forwarded to the owner, §8.1) |
| `get_usage` | Σ `alloc_bytes` (header + payload rounded to `align_bytes`); capacity = `capacity_gb` | not counted |
| `set_backend_identity` | `super()`, tags, then one `_notify_keys_stored(recovered)` | |
| `register_listener` | replay recovered keys to that listener, oldest `gen` first | |
| `list_l2_keys` | own index | not listed |
| `report_status` | `type: "posix_dfs"`, `is_healthy`, `pool_id`, `epoch`, peers, oldest refresh age, `quarantined_bytes`, alloc failures (quarantine vs other), misses by reason, `einval_errors` | |
| `close` | refuse new stores, wait up to `lease_s / 2` for running ones, stop threads, sync data files and log, write `clean_close`, close fds, release the lock last; the adapter first gives its running tasks `lease_s / 2` and raises `RuntimeError` if any is still running (LMCache then leaves L1 open) | |

## 3. On-disk layout and space

```
<root>/registry               4 KiB blocks: magic DFSR, pool_id, crc
<root>/GENERATION             reserved for clear() (PR 5)
<root>/pools/<pool_id>/
  super    block 0, 1: two copies (newest valid (epoch, seq) wins); block 2: O_DIRECT probe
           magic DFSPSUP2, FORMAT_VERSION, align_bytes, slab_bytes, nfiles K, epoch u32,
           boot_nonce u64, seq u64, heartbeat_ctr u64, grace_ms u32, clean_close u8, log_name, crc
  data.<k> k = 0..K-1, sparse (ftruncate); slab i lives in data.<i mod K> at (i div K) * slab_bytes
  log.<epoch>.<n>  manifest of sealed 4 KiB blocks; O_CREAT|O_EXCL, names never reused
```

- **Slabs** (default 1 GiB) are the unit of space ownership; extents never cross
  one. `slab_bytes ≥ 4 × max object` is enforced. PR 1 to PR 4 write **no SLAB records**:
  every slab within `capacity_gb` is active in memory from the start, and on an
  owner start all free space of all slabs is quarantined (§6.1). The SLAB record
  type is reserved and readers skip it; shrink and punch come in PR 6. Type 3
  is below the skippable range (§3.1), but v1 readers already skip it, so a
  SLAB meaning that readers must act on needs a `FORMAT_VERSION` bump.
- **Allocator.** One `ExtentAllocator` (best fit, exact length and most recently
  freed first) per slab, copied from LMCache PR #6955. Placement: choose the
  file first (round-robin per object), then fill-first among that file's slabs
  (fewest free bytes that still fit); fall back to the other files. This keeps
  K-file write and read fan-out while keeping cold slabs drainable.
- **Sparse data files**, not `posix_fallocate` (glibc emulates it with one
  write per block on NFS < 4.2 and CephFS). ENOSPC surfaces at store time and
  is counted. The sum of every pool's `capacity_gb` must fit the
  filesystem's free space and quota; nothing checks it.
- **Written logs.** A new log is filled with 0xFF blocks (they fail the block
  CRC like a hole; 0xFF, not zeros, so zero-detecting storage keeps them
  allocated). Appends then overwrite allocated blocks, so a full filesystem
  fails stores, not the append, whose failure fences the owner (§4 step 5).
  A rotation does need new space: on a full filesystem it fails, removes
  its new log and is retried 60 s later (§6.2); if the current log fills up
  before a rotation succeeds, the rotation inside the append fails and the
  append fences the owner. Copy-on-write and deduplicating storage allocate
  on overwrite anyway; there only the capacity rule above protects the log.
  A new log costs one sequential write of its size (64 MiB at least) per
  rotation or start.
- **Alignment.** `align_bytes` comes from the adapter's `align_kb` (default 4
  KiB; a multiple of 4 KiB that divides `slab_bytes`). Every extent starts and
  ends on it, because slab bases are multiples of `slab_bytes` and the
  allocator's unit is `align_bytes`; replay drops an extent that is not. It is
  recorded in `super` and fixed for the pool's life: a different value at
  reopen raises `PoolMismatchError`. Extents in records and headers stay in
  4 KiB units, so readers do not need the value and the format does not
  change. Setting it to the stripe or block size of a PFS keeps neighbouring
  objects out of each other's stripes or blocks, so a write never shares a
  stripe lock or a parity read-modify-write with another object. It does not
  align the payload: the header is inline, so the payload starts 4 KiB into
  the extent and still spans one partial stripe at each end (chosen for
  one-read loads on NFS). The padding is real: a 32 MiB object needs 33 MiB
  at 1 MiB alignment (3 %) and 36 MiB at 4 MiB (12.5 %), since KV chunks
  are usually powers of two. Neither the benefit nor the cost was measured
  on a PFS.
- **`pool_id` is required**; there is no hostname default.
- **Versioning.** An unknown `FORMAT_VERSION`, magic or non-skippable record
  type fails closed for that pool (reader) or refuses to start (owner); an
  unknown skippable record is skipped (§3.1). Geometry or version that
  differs from the config raises `PoolMismatchError`; there is no silent reformat.
- **Allocator copy.** `extent_allocator.py` was copied from #6955 head 9def7126e,
  and the plugin owns it; the plugin does not wait for #6955. Provenance sits in
  `pool.py` and the README, not in the file; a test pins its sha256.

### 3.1 Object and records

```
object = [header 4 KiB][payload, `length` bytes, zero padded to 4 KiB]   (one extent of
         alloc bytes, a multiple of align_bytes; bytes past the padding are not written)
header = magic DFSPOBJ2, FORMAT_VERSION, key_hash[16], gen u64, ns_gen u64, length u64,
         fmt_fp u64, payload_crc u32, nextents u8 (= 1), extents[8] (file u8, off u32, len u32
         in 4 KiB units, whatever align_bytes is), header_crc
PUT  = type, key_hash[16], gen, ns_gen, length, fmt_fp, payload_crc, nextents, extents[n], keylen u16, key
DEL  = type, gen, key_hash[16]
SLAB = type, file u8, slab u32, state      (reserved, never written in PR 1 to 4)
SKIP = type (≥ 0x80), nbytes u16, body[nbytes]   (skippable class; PR 1 to 4 write only SNAPSHOT_END)
SNAPSHOT_END = SKIP type 0x80, nbytes 0       (last record of a log's compacted snapshot, §6.2)
log block = magic DFSL, epoch u32, block_no u64, nrec u16, nbytes u16, records..., crc u32
```

- `key_hash` = blake2b-128 of `encode_storage_key(key)`; readers index by it and
  never parse key strings (PUT carries it).
- `gen = epoch << 32 | ctr`, `epoch = max(super epochs, epochs in log names, max
  replayed gen >> 32) + 1`, so no `(pool, gen)` repeats even if a zombie clobbered
  both super copies.
- `payload_crc` = crc32 (IEEE) of the payload seeded with `crc32(gen ‖ key_hash)`,
  so a complete foreign object never matches.
- `fmt_fp` = blake2b-64 of (`FORMAT_VERSION`, `metadata.shapes`, `metadata.dtypes`,
  `metadata.fmt`), the lists L1 allocates with. Under a serde wrapper the adapter
  sees a `uint8[estimate]` buffer, so `fmt_fp` then fingerprints only the
  serialized size; store and load use the same estimate, so exact length holds.
  It therefore cannot tell apart two serde settings of equal output size (fp8
  `e4m3fn` vs `e5m2`); the plugin never sees the serde config (core passes it
  only to the wrapper), so a namespace needs one model layout and one serde
  config. Validation proves "the bytes the owner stored for this key with this
  L1 layout", not "bytes this reader's serde can decode".
- `nextents` is reserved: v1 writes 1 and readers reject anything else.
- **Skippable records.** Types 0x80 to 0xFF carry their own length, so a
  reader that does not know one skips `3 + nbytes` bytes and applies the
  records after it; an unknown type below 0x80 still fails the pool closed.
  This lets a later PR add a record that old readers may safely ignore (a
  delete request, §8.1, or an access hint) without a `FORMAT_VERSION` bump.
  Only a record whose meaning readers can ignore without serving wrong bytes
  may be skippable; anything that changes what a reader may serve (a new
  kind of delete, a new extent layout) needs a non-skippable type. A
  skippable record is appended like PUT and DEL: in the same sealed blocks,
  under the same group commit and log-sync rule (§4.1), because a lost
  block is a hole that hides every later record, of any type, from a
  rebuilding reader. A record that overruns its block fails closed. Rotation
  copies only live PUTs (§6.2), so a skippable record lives only until the
  log it is in is replaced. The one exception is SNAPSHOT_END, which
  rotation writes itself after the live PUTs; readers ignore it.
- The log is preallocated by writing it (§3, written logs) and rotated when
  full, so readers do not depend on the server's view of EOF.

## 4. Store and delete (owner)

1. **Fence.** Refuse the batch unless the last successful heartbeat is younger
   than `lease_s / 2` on `CLOCK_BOOTTIME` (suspend counts) and the pool is not
   fenced; reaching that age fences the pool for good (§7.3). Keys in flight
   or already indexed are skipped.
2. **Allocate** extents and gens.
3. **Write** each object with one `pwritev(fd, [header, payload[:aligned], tail_bounce])`;
   only the last partial block is copied. Check every return length; a failed
   extent is quarantined. The PUT is appended only after every `pwritev` of the
   batch has returned. Data is never synced, on any filesystem: a reader
   that sees the PUT before the data gets a validation miss, not wrong bytes
   (§4.1).
4. **Re-read `super`** through the locked fd, unless a check (commit or
   heartbeat) passed less than `super_recheck_s` = `lease_s / 60` (a tenth of
   the heartbeat period, 1.5 s by default) ago on `CLOCK_BOOTTIME`, timestamp
   taken before that read; a higher epoch self-fences. Start refuses
   `lease_s / 60 ≥ 0.9 G`, so the interval stays inside the G − δ freshness
   window (§5.3). What this guarantees: an owner superseded while its lease
   still runs publishes no PUT more than `lease_s / 60` after the epoch bump
   became visible to it. It does not stop data writes: those precede the
   check, and between commits only the heartbeat (every `lease_s / 6`) reads
   `super`. Start refuses rather than warns, so no pool runs with a bound
   it cannot meet; at the defaults (90 s, G = 5 s) it is 1.5 s. This is cheap
   insurance, not the fence in the proof: epoch-named logs already make a
   zombie's appends invisible, and the lease check (step 1) still runs on
   every commit. Bounding it to one read per interval removes a serial round
   trip from most stores on any filesystem. An unclean takeover replays only
   after waiting out the old owner's lease (§7.3), so PUTs a stale owner
   publishes inside the interval are replayed, not lost or overlapped. Heartbeat,
   rotation and clean close always read `super`, because each precedes a
   `super` write.
5. **Append** the batch's PUT blocks (an append never shares a block with an
   earlier one), then `fdatasync` it (§4.1). **Any** append failure (EIO, ENOSPC,
   EDQUOT, ETIMEDOUT on a soft mount) fails the batch and self-fences: the
   blocks may have landed and readers may have applied them, so their block
   numbers are never reused and their extents never return to the allocator.
6. **Publish** to the index, notify listeners, then run the rotation check (§6.2).

**Group commit.** Steps 4 to 6 run under the log lock for every batch whose
writes have returned by the time the lock is free: the first such store takes
them all, re-checks the lease (step 1) and, at most once per
`super_recheck_s`, `super` (step 4), appends once for the
group, publishes each batch and marks it done; the others find their batch
done and return. Each batch joins a group only after its own `pwritev`s
returned, so the lease check follows them and precedes the append that
publishes them. If a check fails, every batch of the group fails and its extents are
quarantined like a failed data write (no PUT names them). Any failure once the
append has started fences the owner first (the PUTs may have landed, step 5),
then fails the whole group. On a sync-exported NFS a 4 KiB append is a
`FILE_SYNC` WRITE, a server-side sync, and a `super` re-read is a READ;
grouping divides the appends by the group size, and the reads are at most
one per `super_recheck_s`.

**Delete:** remove unpinned keys from the index, append DEL (synced as in step 5), then push
`(t_mono_after_append + G, extent)` onto the quarantine FIFO. Only after the
deadline does the extent go to `allocator.free()`. An own key that fails
validation on load is deleted the same way (self-heal).

### 4.1 Visibility, not durability

A cache may lose objects; it must never return wrong bytes. So stores and
deletes order what readers can **see**, and validation (§5) makes up for
what a crash does not keep or a reader cannot see yet. Data writes are never
synced on the store path (only a clean close syncs them); every PUT and DEL
append is synced.

- **Ordering.** Every data `pwritev` of a batch has returned before its PUT
  is appended; a reader acts on an object only after reading its PUT. The
  design does not need the data to be visible to other clients by then:
  data writes may become visible late (on a client that buffers writes,
  only after writeback), and validation turns every not-yet-visible or
  stale data read into a miss. Log and `super` writes are different: they
  need bounded staleness with T ≤ δ = 0.1 G through held fds, that is, once
  an append's or `super` write's `fdatasync` returns, every other client
  sees it within δ, also through an fd it already holds open. Data needs
  only eventual visibility. A refresh that reads an invisible block as the log's end still
  counts as fresh, so a DEL seen later than δ breaks I3 (§5.3) and leaves
  only the CRC between a reused extent and wrong bytes, as with two owners
  (§7.4). It also needs cluster-wide fcntl locks (§7.1), and data writes
  must eventually become visible through an fd that stays open (§10.1). On a
  local filesystem, Linux NFS (the client completes an O_DIRECT write only
  after a `FILE_SYNC` reply or a `COMMIT`, `fs/nfs/direct.c`) and the
  kernel CephFS client a returned O_DIRECT write is visible at once, so
  readers do not miss. On GlusterFS with its default volume options a
  returned O_DIRECT write was not visible to the first read from another
  client in 38 to 49 of 50 trials (write-behind; all visible within 9 ms),
  and with `write-behind off` or `strict-o-direct on` in 0 of 50.
- **Why a late data write gives no wrong bytes.** Until the data lands, the
  extent holds zeros, an older object or a torn mix; none of them carries
  the entry's `gen` with a matching header and seeded CRC (I1, I6), so the
  read is a miss (`header`, `generation` or `crc`). If the owner's client
  dies before writeback, the PUT survives over data that never landed:
  recovery reads no headers (R11), so the entry comes back, and its first
  load fails validation and drops it (own pool: self-heal; peer: a miss
  until the owner loads or evicts it). A write that lands late, after its
  extent was freed and reused (quarantine, takeover, a zombie owner's
  writeback), leaves bytes whose `gen` is not the new entry's, so it is a
  `generation` or `crc` miss for the new object. Wrong bytes would need a
  2^-32 CRC collision. On a client that buffers O_DIRECT writes (FUSE
  `max_write` chunks, write-behind) the header can land before the rest of
  the payload, so every early peer read of a new object is such a CRC trial
  without any violated bound; a client whose returned O_DIRECT write is
  complete (local filesystems, NFS, kernel CephFS, GlusterFS with the README
  options) does not have this exposure.
- **Every append is synced.** The freshness argument (§5.3) needs a
  returned DEL to stay readable while its owner runs on: a lost append
  leaves a hole, a reader that rebuilds the log stops there as at its end,
  stays fresh and never sees later DELs. A brick, server or client cache
  can hold or lose a returned write while the owner keeps running, and the
  plugin cannot tell from the client where that is ruled out, so every PUT
  and DEL append is followed by `fdatasync` before the batch is published,
  on every filesystem. Measured cost on store throughput (one host, 4
  stores in flight, 4 and 16 MiB objects, medians of 5): NFS 4.2 at RTT 0
  and 1 ms and GlusterFS within ±2 %, inside the run-to-run range (an
  O_DIRECT write there is already stable when it returns, so the sync sends
  no extra RPC). Syncing data too would only reduce misses, at a cost: on GlusterFS
  (README volume options, one host, 1 MiB objects, 8 data files) it took 4
  concurrent single-object stores from about 720 to 510 MiB/s, and with
  the README options a returned write is visible at once anyway.
- **GlusterFS volume options.** Every README option is required; a volume
  with the defaults is outside the correctness preconditions. With
  `strict-o-direct off` the performance translators may cache O_DIRECT
  I/O: on the reader side `quick-read`, `io-cache` and `read-ahead` may
  serve a stale `super` or log block, which breaks the δ rule above (I3),
  and on the writer side write-behind may land a header before its payload,
  which makes early reads bare CRC trials. Neither was reproduced: runs
  with the default options gave 0 wrong bytes, the contract checks (§7.1)
  never fired and the qualification check (§7.1) passed with a 0.10 s worst
  round trip, while an unsynced O_DIRECT overwrite was invisible to another
  client in 20 of 20 probes (the plugin syncs every manifest and super
  write). The reader-side caching was not checked against the GlusterFS
  source. Start cannot check them, because a
  client cannot read the volume options.
- **What a crash can lose.** `kill -9` loses nothing that returned: the
  kernel, FUSE daemon, server or device already holds it. A power loss of the owner's host
  or of the storage (device volatile cache, unjournaled extent conversion of a
  sparse file, a GlusterFS brick) can lose any subset of the unsynced writes,
  in any order: recent objects, the log tail (replay stops at the first
  invalid block, §6.1, so the replayed log is a prefix of the appended one),
  DELs, or the data behind a PUT that survived. Recovery may then bring back
  a key whose extent holds old, partial or zero bytes, or a key whose DEL was
  lost while its extent already holds a newer object.
- **Why wrong bytes stay impossible.** Every accepted read matches the entry's
  `key_hash`, `gen`, `length`, `fmt_fp` and extent in a CRC-sealed header,
  and the payload CRC seeded with `gen` and `key_hash` (I1). A `gen` is written
  by exactly one object write (I6), so bytes left by any other write, older or
  newer, torn or zero, fail the header or the CRC; the residual is the same
  2^-32 collision as for a reuse race. The checks do not depend on what was
  synced. Loads drop what fails lazily: an own object that fails is deleted
  (self-heal), a peer's object is a miss on every reader until its owner loads
  or evicts it. Recovery reads no headers (R11).
- **What else syncs** (rare, and it protects pool identity and log choice):
  every `super` write (epoch bump at start, heartbeat every `lease_s / 6`,
  rotation, clean close), a new log before the `super` naming it (§6.1, §6.2),
  and a registry append (§8). `super(epoch + 1)` must be stable before the
  first data write, or a lost epoch could repeat `gen`s (I6).
- **Clean close** refuses new stores and waits for running ones to return,
  then syncs every data file and the log and writes `clean_close`, so no write
  of the closing owner lands after it. A store still running after
  `lease_s / 2` (stuck in I/O) fences the pool and leaves the close unclean;
  its data fds stay open so a reused fd number cannot take its late write.
  A clean restart keeps every published object the storage still
  holds (a sync cannot restore what a storage-side loss already dropped, nor
  help on a device that ignores flushes). If a sync fails, `clean_close` is
  not written and the next start treats the close as unclean.
- **No periodic sync.** It would only bound the loss window, not correctness,
  and that window is already short where it exists: NFS and CephFS O_DIRECT
  writes are stable when they return, and on a local filesystem the heartbeat's
  `super` sync and the journal commit flush the device cache every few
  seconds (not relied on, not measured). On a client that buffers writes
  (GlusterFS write-behind, FUSE), a client crash can lose data whose PUT was
  synced; those entries are dropped on first load.

## 5. Validated read (owner and peers)

1. **Snapshot `r`, then resolve** the entry (R1). `r` is published only after the
   refresh's table changes are applied, so the table seen after the snapshot is
   at least as new as `r`.
2. **Read** with one `preadv(fd, [header, dst[:aligned], bounce 4 KiB])`; the tail
   goes through the bounce, so L1 bytes past the object are never written.
3. **Accept** only if the read length is exact; magic, header CRC and version are
   good; `key_hash`, `gen`, `ns_gen`, `length`, `fmt_fp` and the extent table equal
   the index entry; `length` equals `len(dst.byte_array)` exactly; `fmt_fp`
   equals the destination's fingerprint; the seeded payload CRC matches; and the
   freshness check holds (§5.3).
4. Any failure is a miss with a counted reason. EINVAL is reported as an error.

### 5.3 Freshness: one post-read check

Accept a peer read only if, after `preadv` returns, `now_boottime − r < G − δ`,
with `δ = 0.1 G` and G taken from the peer's `super`. `r` is the start time
(recorded before the `super` read) of the peer's last refresh that **read its log
up to the first invalid block** and published its index changes (R2). A refresh
that stops early (per-tick block cap, error) does not advance `r`.

*Argument.* A DEL whose append returned at owner time t0 (visible, §4.1) frees
its extent at t0 + G or later.
If `r > t0`, the refresh read the DEL and the entry is gone. If `r ≤ t0`, the read
finished before `r + G − δ ≤ t0 + G − δ`, before any reuse. Any pause (GC,
SIGSTOP, queued prefetch, hung `hard` mount) fails closed. Owner reads apply the
same check with `r` = resolve time on the monotonic clock.

*Margin.* δ is spent on the visibility bound of §4.1 (a returned DEL is seen
within δ), so the allowance left inside δ for clock-rate drift is about zero.
The argument compares durations, not timestamps: the owner's G on its
monotonic clock against the reader's G − δ on its BOOTTIME clock, so clock
offsets do not matter, but the two clocks are assumed to run at the same rate.

*Sizing.* `G ≥ 2 × (peer_period + p99_tick)`, `peer_period = ceil(N / 16) ×
refresh_ms`. The plugin logs a warning when N changes and G is too small; remote
hits fail closed meanwhile. Default G = 5 s. Headroom rule: `(1 − watermark) ×
capacity ≥ store_bw × (G + 1 s)`; after a restart all free space is held for G,
after an unclean one from the end of the takeover wait (§6.1).

### 5.4 Checksum

crc32 with `gen` and `key_hash` in the seed: a false accept needs a violated
duration bound and a 2^-32 collision, except on a client that buffers
O_DIRECT writes, where an early read of a new object can see its header
before its payload and the CRC alone decides (§4.1). No seqlock, no `paranoid_reads`, no
sampled or header-only mode: those miss exactly the partial-overlap, zombie and
corruption cases validation exists for. ISA-L crc32 runs at about 29 GiB/s per
core with the GIL released (zlib about 6.5).

## 6. Recovery and rotation

### 6.1 Owner start

1. Module-level owned-pool set (`PoolBusyError` on a second owner in one
   process), O_DIRECT probe and L1 alignment check (§7.2).
2. Lock `super` (one fd for the process lifetime; no fcntl locks on the
   mount: refuse, §7.1) and read both copies. Neither
   valid in a non-empty directory: refuse. Geometry or version mismatch:
   `PoolMismatchError`.
3. Take the epoch `max(prev.epoch, epochs in log names) + 1` (log names carry
   their writer's epoch, so no replay is needed) and write `super` with it, a
   new `boot_nonce` and the old `log_name` into **both** slots before any data
   write. A single late write of the old owner then cannot hide the bump.
4. **Unclean takeover** (previous `super` not `clean_close`): wait
   `W = lease_s / 2 × 1.001 + δ + 1 s` on `CLOCK_BOOTTIME`, counted from just
   before the epoch write, with no `super` writes and nothing indexed or
   written (lookups miss, stores fail). The first heartbeat after `W` reads
   `super`: a higher epoch or a foreign nonce fences; a lower newest copy (the
   old owner overwrote both slots, which may have renewed its lease) rewrites
   both slots and restarts the wait; otherwise it writes one heartbeat and
   goes on. Why this suffices is in §7.3. A clean previous close skips the
   wait.
5. Replay up to the first invalid block: after a clean close the log `super`
   names; after a wait the newest `log.<e>.<n>` of an older epoch whose
   compacted snapshot reached its SNAPSHOT_END record (the old owner may
   have rotated after our first read, so `super` is not trusted here), or
   the log `super` named if no log has one; a missing log replays as empty.
   A log without the record is one whose rotation failed or crashed before
   its `fdatasync`, so it never became current. A complete log that `super`
   never named (a crash between its `fdatasync` and the `super` write, or a
   failed `super` write, which fences) holds the same live set as the log
   before it: rotation holds the log lock, and no append follows a rotation
   that did not switch `super` (§6.2). A DEL cancels the PUT with the same `gen`; overlapping extents keep
   the higher gen; extents outside the configured slabs are dropped; a gen of
   this or a later epoch refuses start. **No header reads** (R11): the CRC
   check on load and delete-on-failure self-heal. After a power loss the
   replayed prefix can be shorter than what readers applied, and its entries
   can name extents whose data did not persist or was overwritten after a
   lost DEL (§4.1); nothing in the unsynced tail is trusted beyond what a load
   validates.
6. Write the compacted `log.<epoch>.<n>` (O_EXCL, `n + 1` on EEXIST) ending
   with SNAPSHOT_END, `fdatasync`, check the lease and `super`, then write
   `super` naming it.
7. **Only now** start the takeover quarantine (R3): every free byte of every slab
   enters the FIFO at `now + G`. This covers entries recovery dropped
   silently (including PUTs readers applied whose log blocks a power loss
   lost): readers can see that they are gone only once the new `super` is
   durable. The old owner's lease ran out before the replay (step 4), so the
   lease term the quarantine used to carry is gone. Old data that lands late
   on those extents can come from a zombie's in-flight writes, or on a client
   that buffers writes from a published write still in that client's
   writeback; R7 leaves both to validation. Every other `log.*` is unlinked
   after G (orphans of crashed rotations).
8. **Accounting** (R5): nothing in `__init__`; one `_notify_keys_stored(recovered,
   sizes)` in `set_backend_identity`, or at the end of the takeover wait if
   that comes later (listeners register later), and a replay in
   `register_listener`. Recovered bytes are counted exactly once.

A brand-new pool needs no quarantine: no reader can hold an entry for it.

### 6.2 Online rotation

When `log_blocks > max(1024, 4 × live_blocks)`, the log is older than 1 h or the
preallocated log is full, under the log lock and after the triggering batch is
published: write `log.<epoch>.<n+1>` (one PUT per live key, then
SNAPSHOT_END), `fdatasync`, fence-check and write `super` naming it, unlink the
old log G later. A failure before the `super` write (ENOSPC while filling,
a failed sync) unlinks the new log, fencing the owner if even that fails, so
no complete log newer than the current one is left behind while appends go
on (§6.1 step 5); the name is not reused. A size or age rotation that failed
is retried only 60 s later, as each attempt writes a whole log. The owner
adopts the new `super` only after its write succeeds; a failed `super` write
self-fences, because the owner no longer knows which log readers follow. No append
goes to a log before the `super` write that names it completes. Rotation drops
nothing without a DEL, so it never starts a quarantine. Cold replay is bounded by
`max(1024, 4 × live_blocks)` blocks.

## 7. Ownership and fencing

### 7.1 Locks and the contract checks

- fcntl locks are per process and released by closing *any* fd on the file, so
  the plugin keeps a module-level fd table (one fd per `super` or `registry` path,
  reference counted) and a set of owned pool directories.
- The pool's single-writer rule rests on one requirement: **fcntl locks must
  be cluster-wide**, and a lock held by a dead client must be dropped by the
  filesystem within bounded time (a lease). A node-local lock lets two
  servers own one pool (§7.4); a lock that never expires blocks the next
  owner with `PoolBusyError` until it is released, which costs availability,
  not correctness.
- **No filesystem names.** The code never reads the mount type. Start fails
  with `MountRefusedError` if the O_DIRECT probe fails (§7.2) or if taking the
  pool lock fails with `ENOSYS`, `EOPNOTSUPP` or `ENOLCK` (no fcntl locks on
  the mount).
- **Contract checks against live peers.** Whether locks reach other clients
  and whether a held fd sees other clients' writes cannot be tested by one
  client, so each reader tests them against every peer it indexes, on the
  peer's first refresh and every 50th after (the log probe from the 51st,
  once the first refresh has read the log; `CONTRACT_CHECK_TICKS`; a peer
  is refreshed every `ceil(N / 16) x refresh_ms`):
  1. *Lock reach*, once per epoch of the peer. `F_GETLK` on the peer's
     `super`. The owner holds that lock from open to close, so if `F_GETLK`
     saw it free and the peer then writes `super` again in the same epoch
     without a clean close (its next heartbeat, within `lease_s / 6`), this
     client cannot see the owner's lock. That pool's keys miss
     (`peers_failed`) until it starts a higher epoch. Either side's mount may
     be at fault, so the reader does not fence its own pool; if its own
     mount is the broken one, the other readers fail its pool closed in the
     same way. Probing once per epoch misses a lock lost later in the epoch,
     and in exchange does not fail a pool whose late write follows an
     expired lease.
  2. *Held-fd visibility.* Read the peer's `super`, and the log block after
     the held fd's tail, through newly opened fds. If the fresh `super` is
     newer than the one the held fd returned, or the fresh fd reads a valid
     block there, the held fd must return it by the first refresh that
     starts `δ = 0.1 x G` later
     (measured from the fresh read, not from the writer's `fdatasync`, so it
     is a little stricter than the contract). If not, this client's reads
     are stale: it stops reading every peer (misses as `contract`), its owner
     fences its pool, which then stops storing and serving, and
     `report_status` shows `contract_violation`.
  Pools owned by the same process are skipped: a process never sees its own
  locks as conflicting, and closing the probe fd would drop them. A check
  needs a live peer, so a violation is found up to 50 refreshes of that
  peer plus one of its `super` writes after it starts; until then the read
  validation of §5 bounds what a reader accepts.
- What the checks cannot see: a cluster-wide lock without a lease (see
  above), staleness that a fresh open shares, and data visibility, which may
  be late anyway (§4.1). The qualification check
  (`python -m lmcache_l2_plugins.posix_dfs.qualify`, run on two or more
  clients before use) also sees staleness that a fresh open shares: each
  client echoes the other clients' `super`-sized overwrites and log-sized
  appends through held fds, so a round trip bounds visibility in both
  directions on one clock (conservatively: it includes up to two polling
  intervals and the echo's `fdatasync`). Every block carries a run nonce, so
  files of an earlier run never count. It tests the clients and load it runs
  on only, and a pass does not replace a precondition the client cannot
  test, such as the GlusterFS volume options (§4.1).
- **Known techniques.** The epoch in every header and `gen` is a fencing
  token: a zombie's late write is rejected by readers, not prevented. The
  wait of `lease_s / 2` after taking the lock before replay plays the role
  of Chubby's lock-delay. A commit watermark (the owner writing its last
  synced log block into `super`) was considered for the log check. Log
  blocks are write-once and sealed, so a reader never applies a partial
  commit; the watermark would add a lag detector that, unlike the
  fresh-open check, also sees log staleness that a fresh open shares, as
  long as `super` is fresher, and needs no extra open. To be timely it needs
  one more synced `super` write per append: on NFS 4.2 (one host, 4 stores
  in flight, medians of 5) that cost 3.6 to 7.4 % of store throughput at
  RTT 0 and 16 to 34 % at RTT 1 ms. Written only with the heartbeat
  (`lease_s / 6`, 15 s by default) it would lag by more than `grace_s`, and
  either way it is a format change, so the fresh-open check is used.

### 7.2 O_DIRECT

- Data, log and `super` fds are O_DIRECT; a 4 KiB write and read probe runs at
  start. `l1_memory_desc.align_bytes ≥ 4096` is required (as raw_block does).
- O_DIRECT is required: if the probe fails with EINVAL, start fails with
  `MountRefusedError`, on any filesystem. Buffered I/O is not coherent
  across clients: another client's page cache is not invalidated by our
  writes, a stale cached page can mix with a new one, and only the payload
  CRC would stand between such a read and wrong bytes. All I/O lengths are 4 KiB
  multiples; a buffer whose address is not aligned (only possible without an L1
  descriptor) is copied through an aligned bounce and counted.

### 7.3 Zombie owner

- Heartbeat every `lease_s / 6` (default lease 90 s): read `super`
  through the locked fd, check epoch and `boot_nonce`, write `heartbeat_ctr + 1`.
  Any error on that read or write, or a higher epoch, self-fences, as do
  EIO, EBADF, ESTALE and ENOLCK on a data write (stop all writes, report
  unhealthy). A lower epoch (a zombie's late `super` write) is rewritten.
- A writer whose heartbeat age reaches `lease_s / 2` fences for good and
  reports unhealthy: no store, delete, rotation, clean close, and no later
  heartbeat renews it (a successor may have waited the lease out and
  replayed). The age is checked at the start of a batch, before every data
  `pwritev` and again before its append, so at most one data write per I/O
  thread is issued after the limit. The age counts from just before the
  heartbeat's `super` read and uses `CLOCK_BOOTTIME` (R6), so a suspended
  owner resumes fenced; the quarantine may stay on the monotonic clock
  because a stopped clock only delays reuse.
- **Takeover wait** (§6.1 step 4). It does not depend on how long the
  filesystem takes to drop a dead client's lock. Let B's epoch bump be
  visible at t_B (both slots written, plus δ). An old owner A that reads
  `super` after t_B sees the higher epoch and fences, so every heartbeat A
  completes started before t_B, unless A overwrote both of B's slots; B
  writes nothing during the wait, so its final read sees that and restarts.
  A therefore issues no batch, data write or append after
  `t_B + lease_s / 2`, B's wait W covers that with δ, a clock-rate allowance
  of 10^-3 and 1 s, and B's replay sees A's final DELs and PUTs. An append
  A issued before its limit that returns later (a pause between the check
  and the I/O) goes to A's log, which B has already compacted away from:
  harmless, as A cannot start a reusing batch. This rests on the contract
  of §4.1: if held-fd `super` reads could stay stale beyond δ, an
  unpartitioned A would never see B's epoch, its heartbeats would keep
  renewing, and reads would fall to the CRC alone. Not covered: a guest
  whose `CLOCK_BOOTTIME` stops while its VM is paused (unverified for
  common hypervisors), which resumes with a fresh-looking lease.
- **Residual (R7).** On NFS and Gluster, writes issued between the partition and
  `last_heartbeat + lease_s / 2` can land after takeover: their count is bounded
  by the I/O pool depth (on a client that buffers writes, by its writeback
  window, and they include writes that returned and were published), their
  time is **unbounded** (a `hard` mount retransmits
  after the heal, against any later incarnation). The takeover wait covers
  only writes issued before the limit that complete normally, and
  `clean_close` of incarnation e says nothing about a zombie of e − 1. Only validation catches these writes, which is why owner CRC
  checks and DEL-on-failure stay.

### 7.4 Two owners of one pool (locks that are not cluster-wide)

If the lock is node-local (a mount whose fcntl locks stay on the client),
servers on two nodes can both open one pool. Readers fail such a pool closed
once they see its lock missing (§7.1); what follows is what the two owners
themselves do.

- **Sequential starts** (B starts after A's epoch bump is durable). B reads
  `super`, takes epoch `e + 1` over A's `e` and, as A's close was not clean,
  waits out A's lease before it replays (§6.1, §7.3). A fences at its next
  `super` check: the first group commit `super_recheck_s` or more after its
  last check, or the next heartbeat (at most `lease_s / 6`), and at the
  latest at heartbeat age `lease_s / 2`. Everything A appends until then is
  in A's log when B replays it, so B indexes A's final state; A's reuse of an
  extent after its own DEL is replayed as such instead of overlapping an
  entry B holds live. If A closed cleanly first, B does not wait, and A
  writes nothing after its clean close.
- **Concurrent starts** (both read `super` before either writes). Both take
  the same epoch with different `boot_nonce`s; `O_EXCL` gives them different
  log names (assuming `O_EXCL` is atomic on the filesystem). Their `gen`s
  repeat (I6 is violated), and both allocate from the same free space, so
  their extents overlap. Each `super` check fences on the same epoch with
  another nonce, so an owner fences once it reads the other's copy; the one
  whose copy is the newer one may run until the other overwrites both slots.
  Neither is guaranteed to stop before it has written.
- **Wrong bytes.** Validation does not assume one writer. An accepted read
  must match `key_hash`, `gen`, `length`, `fmt_fp`, the extent and the payload
  CRC seeded with `gen ‖ key_hash` (I1). The other owner's object at the same
  bytes differs in at least one of these unless it is the same key with the
  same `gen`, extent and length; then the headers still differ in the CRC
  field unless the payloads are equal, and equal payloads are the bytes
  stored for that key. A torn mix of the two fails the CRC. So a wrong
  accept still needs a 2^-32 CRC collision. What two owners remove is the
  other factor: with one owner a collision also needs a violated duration
  bound (§5.4), a power loss or a zombie's late write (§0), while with two
  the other owner overwrites extents a reader still holds as live, with no
  DEL that reader sees and no quarantine, so every read that overlaps such
  a write is a collision trial.
- **Lost data.** Objects of both owners are overwritten, logs are unlinked
  under the other's readers, and both may fence; recovery after that keeps
  whatever validates. This is a configuration error, not a supported mode,
  which is why readers fail a pool closed when they see its lock missing
  (§7.1).

## 8. Readers (PR 4)

- **Registry:** register under an fcntl lock (overwrite a torn last block,
  otherwise append). Readers read from their last index, 1 block then doubling
  while valid, and stop at the first invalid block. A reader keeps the registry
  open (no OPEN/CLOSE per tick), `fstat`s it before each read (FUSE clips O_DIRECT
  reads at the cached size) and reopens it on ESTALE, ENOENT, EBADF or an inode
  change, checked every 50 ticks.
- **Tick** (every `refresh_ms`): at most 16 peers polled round-robin, at most 32
  peers indexed (own pool excluded; the registry itself is unbounded). Per
  peer: one `super` read and a log-tail read from the next block. Reopen by
  path on ESTALE, ENOENT or EBADF; compare inode numbers every 50 ticks. No
  idle backoff, because a peer is servable only while it is refreshed.
- **Index slots go to live pools.** Registry blocks are never rewritten or
  removed, so a gone pool stays registered (and keeps its registry index,
  the pool slot of §8.1). Each reader picks its ≤ 32 peers on its own; nothing
  is written and readers need not agree.
  - *Dead*: an indexed peer whose completed refreshes saw the same `super` (or
    none: missing directory, torn copies, I/O errors) from the first to the
    latest of them over at least `DEAD_AFTER_S` = 10 min of the reader's
    `CLOCK_MONOTONIC`. A live owner rewrites `super` every `lease_s / 6` and
    fences itself after `lease_s / 2` without a heartbeat, so 10 min is
    hysteresis, not a safety margin (it assumes `lease_s` well under 20 min).
    A refresh in flight counts for nothing, so a peer blocked in a syscall is
    never dead, and a reader that is stalled, stopped or slow cannot turn its
    own lag into a verdict: the span is between refreshes it completed. A dead
    peer still serves its objects (its log is still tailed and nobody reuses
    its extents), so it is dropped only for a waiting live pool, the one
    unchanged longest first.
  - *Seen alive* (unindexed pools): while any pool is not indexed, the
    registry thread probes one unindexed pool's `super` per tick, at most once
    a second: never-probed ids first, then round-robin (shared fd table,
    read-only, released at once). Let `W = max(180 s, 2 × probe cycle)`. A
    pool is alive when a probe sees a change within `W` of the previous change
    (one zombie's late `super` write is not a live owner), and stays alive
    for `W` after it.
  - At the end of each tick (after its kicks, so an idle peer stays idle), a
    pool seen alive replaces a dead peer that has no refresh and no load in
    flight; the dropped peer is marked retired under the peer-set lock (new
    loads skip it), its refresh thread closes its fds, and its id goes back to
    the unindexed list. A pool that returns (restart, takeover, a recreated
    directory) is seen alive and re-indexed once a slot is dead. Like a reader
    start, re-indexing reads the pool from `(epoch, seq)` 0, so it may take one
    older `super` copy; validation (I1) covers that. A peer failed by an
    unknown format version goes dead after 10 min and, while a pool waits, is
    re-indexed afresh (and fails again) whenever it wins a slot.
  - So a pool loses its slot only after 10 min without a visible `super`
    write, and only to a pool writing `super` now; with more than 32 live
    pools the first 32 keep their slots. `peers_not_indexed` counts every
    unindexed id, dead ones included; `peers_not_indexed_live` counts those
    seen alive (waiting for a slot). A reader learns deadness only from its own
    refreshes, so after a reader start its slots turn over 10 min later at the
    earliest.
  - Cost while some pool is unindexed: at most one `super` open, read and close
    per reader per second on the registry thread (a probe that blocks delays
    only discovery, like a blocked registry read). Registry growth is 4 KiB per
    pool id ever registered, each block read once per reader; REQ_DEL's `u16`
    pool slot (§8.1) caps a namespace at 65,536 ids ever registered.
  - Not chosen: a RETIRE registry block (an older reader stops at the first
    block that is not a pool id and would lose every pool after it, and any
    server appending one needs agreement on deadness); an operator drop
    command (manual, and still needs the reader side); `stat` mtime of `super`
    (cross-host clocks, and a `stat` can wait on a cap recall). Data files of
    dead pools stay until orphan reclaim (PR 6). The on-disk format is
    unchanged, so a reader without this rule keeps indexing the first 32
    registered.
- **One refresh thread per peer.** The tick kicks up to 16 idle peers, waits
  for them at most `refresh_ms` and skips a peer whose last refresh has not
  returned. A peer whose files block (a partitioned owner whose CephFS caps the
  MDS holds until the session times out, a hung `hard` mount) stops advancing
  its own `r` and fails closed alone; the others stay fresh. `peers_refreshing`
  counts peers with a refresh in flight.
- **Stuck peer loads are capped.** A peer load in flight for longer than
  `refresh_ms` is stuck; while `num_workers // 2` are stuck on one peer or
  `num_workers − 1` on all peers, new loads from that peer miss as `busy` at once,
  so loads blocked on one peer's files cannot take every peer-load thread (needs
  `num_workers ≥ 2`). Concurrent loads that are not stuck are never capped
  (capping them made 85 to 95 % of healthy concurrent loads miss as `busy`), so
  the bound is: loads that start within `refresh_ms` of a stall are not capped
  and can take every peer-load thread until the filesystem returns; after that,
  at most `num_workers − 1` threads stay stuck. A load task with any key outside
  the own pool runs on a separate executor of `num_workers` threads, so stuck
  peer loads never take the threads of own stores and loads. Once
  that peer's `r` ages past `G − δ` its loads miss as `stale` without I/O.
  Opens and last closes of shared fds lock per path, so a hanging open of one
  peer's `super` does not block other files.
- **A blocked metadata call on one file ages only what depends on it.** The
  registry is read on its own thread, like a peer: the tick waits for it at
  most `refresh_ms` and skips it while a read is in flight, so a registry
  `fstat` that blocks delays only the discovery of new pools. Readers open
  the registry and every peer file read-only. A DFS with per-client
  capabilities, locks or tokens (CephFS caps, for example) can make one client's `stat` wait until another client returns a
  write grant, and a partitioned client returns nothing until its session or
  lease is evicted. A reader that holds a file only read-only holds no write
  grant on it, so another client's `stat` never waits for a partitioned
  reader to give one back. This is reasoned from the grant models. On
  kernel CephFS (one host) a partitioned owner's pool failed closed until
  the MDS dropped its session (about 30 s) while the other peer stayed
  fresh; it is not validated on other filesystems of this kind, and it does not cover read
  grants a writer must revoke (a CephFS writer revoking readers' cache
  caps); the thread split is what confines any remaining wait to one pool.
- **A partitioned reader can stall owners (limit).** On filesystems with
  per-client locks, tokens or caps (possibly CephFS caps; not validated), a
  partitioned reader may hold read
  grants that an owner's write must wait for until that client is evicted.
  If that takes longer than `lease_s / 2`, the owner fences itself, so one
  unreachable reader can stop stores on every pool it was reading; reads stay
  correct. The inode check (`fstat` and `stat` every 50 refreshes) stays: on
  filesystems that keep an unlinked file readable through an open fd, it is
  the only way to notice a wiped and recreated pool.
- **Rebuild** after a new `log_name` runs on that peer's refresh thread (R8),
  off the tick path; only that peer fails closed meanwhile. A reader never moves
  to a lower `(epoch, seq)`: an older `super` copy (a zombie's late write over
  the newest slot) keeps `r`, so the peer ages until the next heartbeat
  instead of being rebuilt from a log that no longer gets DELs. A replaced
  `super` (inode check) resets this, because a recreated pool restarts at
  epoch 1.
- **Index** (R9): one table per peer, `dict[key_hash → row]` plus numpy row arrays
  (gen, length, fmt_fp, crc, extent). Tables of different peers never merge; a
  DEL removes a row only if `gen` matches; a rebuild swaps that peer's table.
  Lookups probe peers in slot order. Open addressing is added only if
  measured memory requires it.
- Fleet read rate ≈ `N × (2 × min(N, 16) + 1) / refresh_ms`; beyond 32 servers,
  shard namespaces.

### 8.1 Delete requests (future PR 5, design only)

"Only the owner deletes" is the single-writer rule and stays. "Only the
owner may *request* a delete" is a gap: core sends a delete to whichever
server it picked, not to the key's owner.

- **How deletes reach an adapter today** (LMCache dev `a8e61ee57`). The
  per-server `L2EvictionController` calls `adapter.delete(keys)` with keys
  from its own policy, which learns only the keys this adapter reports
  (own keys). The coordinator's `FleetEvictionController` sends each batch,
  as `DELETE /cache/objects` (tier `l2`), to **one random** registered
  server (`execute_evictions`), and `POST /cache/delete` sends to the
  `instance_id` the caller names. Under `shared: true` the coordinator
  records no owner for a placement, so it cannot route by owner. The server
  calls `adapter.delete(keys)`; posix_dfs deletes its own keys and ignores
  the rest (§2), with no event. The coordinator keeps a key in its LRU until
  a delete event arrives and re-plans it every pass, so a key reaches its
  owner with probability about 1/N per pass: quotas converge after about N
  passes. The HTTP reply counts every passed key as deleted
  (`object_service.delete_objects`), so it overstates what a non-owner did.
- **REQ_DEL.** A server whose `delete` gets a key looks it
  up in its peer tables and appends, to **its own** log, one
  `REQ_DEL(pool slot u16, key_hash[16], gen u64)` per peer copy it indexes,
  also when it owns a copy itself (the key may live in several pools, and the
  coordinator's single placement is gone after the first delete event)
  (the pool slot is the pool's registry index; a `gen` is unique only within
  a pool). It is a skippable record (§3.1), so a reader that predates it
  skips it and its owner keeps today's behaviour. It is appended and synced
  like DEL (§4.1). The requester never touches the peer's files.
- **The owner applies it.** Every owner already tails the logs of the peers it
  indexes (at most 32, chosen per reader, §8; a request from a requester the
  owner does not index waits for the coordinator's retry to land elsewhere). A
  refresh that reads a REQ_DEL naming the owner's own pool queues
  `(key_hash, gen)`; the owner's I/O path (not the refresh thread, so a
  slow own-pool append cannot age a peer) deletes the key exactly as a
  local delete would: only if the live entry's `gen` equals the request's
  and the key is not pinned, with a DEL, a quarantine and a delete event.
  Otherwise the request is a no-op. So a request for an object that was
  since deleted or replaced (a new `gen`) can never remove the new one.
- **Takeover inherits pending requests for free.** Requests live in the
  requesters' logs, not in the owner's. A new incarnation of the pool, on
  any host, rebuilds its peer tables from every peer's current log and sees
  each request whose `gen` still names a live entry (compaction keeps
  `gen`s, §6.1).
- **Requests are best effort.** A request lost with a log hole, with the
  requester's rotation (compaction copies only live PUTs, §6.2) or because
  the requester stops, is retried by the next coordinator pass, which
  re-plans every key without a delete event. The owner's delete event is
  what clears the coordinator's LRU, so the loop closes without a reply.
  Duplicate requests are idempotent through the `gen` check.
- **What it does not change.** One writer per pool (I5), DEL ordering and
  quarantine (I2), and peer table rules (I9: a REQ_DEL never touches a peer
  table). Cost: one record per requested copy in the requester's log and
  one owner refresh period of latency.
- **Why not coordinator fan-out.** An earlier note (fleet-eviction study)
  preferred sending each batch to every server when the backend is shared.
  That is a core change, multiplies delete RPCs by N, and helps only the
  coordinator's eviction loop, while `POST /cache/delete`, operators and any
  future caller still reach one server. REQ_DEL keeps "a delete on any
  server of a shared backend reaches the owner" inside the plugin, with no
  core change and no extra RPCs. It supersedes the fan-out recommendation.

### 8.2 Remote accesses and store-time dedup (future, design only)

Two gaps follow from single-writer pools: an owner's LRU never sees the
reads other servers make of its keys, and two servers can store the same key.
Both can be closed inside the plugin, together:

- **Access hints.** A reader appends an ACCESS record (pool slot, key hash)
  to its own manifest for a peer key it loaded, at most once per key per
  interval (for example 60 s), in its next group commit. The owner already
  tails that log (§8) and passes its own keys to `_notify_keys_accessed`, which
  feeds the per-server L2 eviction policy. Owners that do not index the reader
  (more than 32 pools) miss its hints. Cost: log space and syncs in proportion
  to the distinct peer keys read per interval; one new record type.
- **Store-time dedup.** A store skips a key that a fresh peer lists and
  reports it stored, without counting it in usage. LMCache does not store keys
  it prefetched from L2, so duplicates come only from servers that computed
  the same KV themselves; this removes the case where the peer published
  first, not two stores within one refresh tick. Without access hints it
  would leave the single copy to an owner whose LRU cannot see who reads it.

To measure before building: duplicate bytes and hit rate with several servers
on one workload, with and without both.

## 9. Invariants (each has a test)

| # | invariant |
|---|---|
| I1 | A load succeeds only if exactly `length` bytes were read and magic, header CRC, version, `key_hash`, `gen`, `ns_gen`, `length`, `fmt_fp` and the extent table equal the entry, `length` equals the destination's length, `fmt_fp` equals the destination's fingerprint and the seeded CRC matches. Otherwise bit 0, and L1 bytes outside the object are never written |
| I2 | An extent is handed out again only ≥ G after the point at which readers can see it is gone: its DEL append returned, or a `super` naming a log without it is durable (takeover: G after the compacted log's `super`; after an unclean close that comes only after the takeover wait) |
| I3 | A peer read is accepted only if `now_boottime − r < G − δ` after the read, `r` being the start of a refresh that began before the entry was resolved, read the log to its first invalid block and published its changes |
| I4 | Visibility ordering: data `pwritev` returned → PUT appended → index publish; DEL appended → quarantine timestamp. Data is never synced; every PUT and DEL append is synced before it is published (§4.1). A peer that reads a PUT before its data is visible, a crash before writeback or a power loss may leave a PUT over old, zero or partial data, and validation (I1) makes every such read a miss (an own entry is dropped on first load), never wrong bytes. Synced: `super(epoch + 1)` before the first data write, a log before the `super` naming it, the `super` naming a log before the first append to it, data files and log before `clean_close` |
| I5 | At most one unfenced writer per pool. A writer self-fences for good at heartbeat age lease/2 (BOOTTIME), on a higher epoch, EIO, EBADF, ESTALE or ENOLCK. After an unclean close the next incarnation replays and writes only after waiting lease/2 + δ + 1 s (with a 10^-3 clock-rate allowance) from its two-slot epoch bump, restarting the wait if an older copy replaced both slots. A log is written only by the incarnation named in it |
| I6 | No `(pool, gen)` is reused; `gen` increases strictly across incarnations |
| I7 | Every slab byte is in exactly one of {live, in flight, quarantined, free}; each extent is freed exactly once |
| I8 | Replay yields the index of a prefix of the appended log: all of it after `kill -9` or a clean close, possibly less after a power loss (which can also undo the unlink of a failed rotation's log, whose snapshot is such a prefix); rotation never loses a published key; readers change logs only through `super` |
| I9 | A peer entry is removed only by a DEL with a matching `gen` or by replacing that peer's table; peer tables never merge |
| I10 | Usage equals Σ `alloc_bytes` of own live keys; recovered keys are counted once; events carry the backend identity |
| I11 (PR 5) | No load that starts after `clear()` returns succeeds on an object with an older `ns_gen` |

## 10. Filesystem notes and limits

- **Fail-closed side effects.** If the log fills up while the heartbeat is
  older than `lease_s / 2`, the rotation inside the append is refused and the
  append fences the pool, so one stale moment costs a restart. A peer whose
  refresh raises an unexpected (non-I/O) error is failed until the reader
  restarts, or until it goes dead and loses its slot to a waiting pool and is
  later re-indexed afresh (§8). Both trade availability for never serving unverified state.

- Functional and correctness tests on one host (four clients in network
  namespaces), with no wrong bytes: local filesystems (CI); NFS v4.2 (knfsd),
  GlusterFS 11.1 and CephFS with the kernel client (MicroCeph 19.2.3, one OSD
  host) with this PR series; Lustre 2.17.0 (ldiskfs, `flock`; one server and
  four client VMs on one host) with this PR series; NFS v4.1 and a pNFS
  flexfiles smoke test at an earlier revision of the series. On Lustre a
  takeover after a client is cut waits for the server to evict that client
  (about 100 s at the default timeout): the new owner's open gets
  `PoolBusyError` until then. Other filesystems are used at the
  operator's risk of meeting the contract above. On a DFS that revokes
  per-client grants, a partitioned client keeps them until its session or
  lease is evicted, so other clients' I/O on files it holds blocks until
  then; §8 confines that to the pool it owns.
- The CRC is not a MAC: anyone with write access to `root` can inject KV that
  validates. One namespace per tenant.
- **Correctness preconditions** (README): (1) a returned data write
  becomes visible to other clients eventually, also through an fd they hold
  open (until then their reads miss); (2) a returned log or `super` write
  (synced) is visible to every client within δ,
  also through a held fd, and no client cache serves an older copy of
  those blocks (on GlusterFS: the README volume options, §4.1); (3) a
  returned `fdatasync` reaches stable storage (NFS `sync` exports); (4) nobody accesses pool files with buffered I/O (a
  page-cache copy on one client is not invalidated by another client's
  O_DIRECT write). Precondition (2) through held fds of `super` and the
  log, and the lock requirement, are checked against live peers (§7.1),
  and between chosen clients by the qualification check; the rest are
  assumed.
- **Follow-up: contract hardening** (not implemented). Three steps would
  turn more of the contract from assumed into checked or tolerated: (1) a
  64-bit payload check (CRC-32 and CRC-32C as `FORMAT_VERSION 2`), so a
  read that mixes two writes is a 2^-64 trial instead of 2^-32, whatever
  the filesystem's ordering; (2) a zombie detector: an owner or reader that
  sees a lower-epoch `super` copy whose `heartbeat_ctr` keeps advancing
  after a takeover reports the pool unhealthy and fails it closed instead
  of only rewriting the slot; (3) a revalidate mode that reopens `super` and
  the log on every refresh (§10.1), which would make close-to-open
  filesystems usable at the metadata cost estimated there.
- `clear()` and RL weight resets come in PR 5 (after LMCache #6328): a namespace
  tag fence, not a weight reset by itself; every server must reset its L1 too.
- Exports must be `sync`: an `async` export acknowledges `COMMIT` before the
  data is stable, so a server crash while owners run on could lose a returned
  DEL (breaking freshness, §4.1) or a synced `super` (the epoch bump I6
  depends on), not only objects.

### 10.1 Close-to-open filesystems

On a client whose held fds do not see other clients' in-place overwrites,
the held-fd check of §7.1 stops peer reads and fences the owner. Measured on
JuiceFS with a Redis metadata
engine, one host, four FUSE clients: an fd held open did not see another
client's in-place overwrite within the 15 s probe; a write past EOF was seen
through it after about 0.1 s; a reopen saw everything; a returned O_DIRECT
write without `fsync` reached other clients only about 1.2 s later. Readers
keep `super`, log and data fds open (§8), so on such a client a peer does not see
a new `super`, a new log block written over the preallocated log, or an
object written into an extent. Supporting
it would need one of:

- **Reopen on refresh.** Reopen `super` and the log on every peer refresh,
  and a data file before every peer load (or once per refresh, with loads
  only through fds opened after the refresh that published their entry).
  Cost: each open and close is a metadata-engine round trip, and the fleet
  adds one open/close pair per `super` or log read, `N × 2 × min(N, 16)` per
  `refresh_ms` (about 5,000 pairs/s at N = 32 and 200 ms), plus one pair per
  peer load. A reopen sees only what the writer's client has flushed, so
  data written into an extent would still be a miss until writeback, as
  on any buffering client (§4.1).
- **Append-only layouts.** Write the log only past EOF, so a held fd sees
  new blocks (after about 0.1 s). This conflicts with the 0xFF-prefilled
  log (§3): prefilling puts EOF at the log's end, so every append is an
  in-place overwrite that a held fd never sees. Dropping the prefill gives
  up "a full filesystem fails stores, not the append" (object-store-backed
  JuiceFS rarely fills, but quotas can). `super` is rewritten in place on
  every heartbeat, so it would need its own reopen or an append-only
  sequence of copies, and data extents are reused in place, so data would
  need write-once slab files reclaimed whole (the append-only slab policy
  of §10), a format and allocator change.

Neither is implemented. Reopen on refresh is the smaller change; whether its
metadata load is acceptable needs a measurement on a real close-to-open
deployment.

## 11. PR series

| # | contents | evidence |
|---|---|---|
| 0 | this document | review |
| 1 | on-disk format and the O_DIRECT probe (§3, §3.1, §7.2), allocator (copied from #6955), plugin.toml | encoding, checksum and probe tests; allocator tests with a sha256 pin |
| 2 | owner pool: store, delete, validated own read, group commit, recovery, rotation, fencing, takeover wait (§4 to §7) | unit tests per invariant, crash and rotation windows, simulated power loss (unsynced writes dropped), kill -9 mid-store |
| 3 | L2 adapter, plugin registration, README, docs pages | adapter and loader tests, single-server e2e |
| 4 | registry, refresh, per-peer index, freshness, peer reads (§8), contract checks (§7.1); hand-run multi-client harness `tools/posix_dfs_matrix/` | two-process cross-read test, reuse race, two-server e2e on a local directory; the harness (four netns clients of one NFS, GlusterFS or CephFS server, not in CI) for cross-client hits, kill -9 and takeover, reuse races, partitions |
| 5 | `clear()` with `GENERATION`; REQ_DEL (§8.1) | lookup hit → `clear()` → load miss through the real server; a delete sent to a non-owner removes the key from its owner, a stale `gen` is a no-op |
| 6 | orphan reclaim, `global_capacity_gb`, slab drain and punch | fake clock, kill and adopt |
| 7 | multi-extent objects, only if `alloc_failure_count` shows a need | allocator simulation |

Throughput was measured on one host only (NFS and GlusterFS exporting tmpfs,
with netem delay), so it says nothing about multi-node scale; performance on
real multi-node DFS deployments is to be measured on such clusters.
