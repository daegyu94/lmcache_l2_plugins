# manifest_fs: a shared L2 namespace on a POSIX distributed filesystem

Design of the `manifest_fs` plugin (`lmcache_l2_plugins/manifest_fs/`). User-facing
setup is in the plugin README.

## 0. Premise

- A KV object is immutable and recomputable: one storage key names one byte
  string under one model and serde config (LMCache keys hash the token
  prefix), and a lost object is a recompute.
- So discovery delay, misses, duplicate copies and losses after failures are
  acceptable. **Returning bytes that are not the object stored under the
  requested key is not.** That is the only safety property (S), and every
  mechanism below either serves S or is there for liveness.
- Weight updates under unchanged keys (RL training) break the first point;
  §10 covers them.

## 1. Scope

- One namespace `root` on a POSIX DFS. Every LMCache MP server owns one pool,
  is its only writer, and reads every other pool directly. No RPCs between
  servers, no core changes, Python only (`isal` optional for a faster CRC).
- Not a replacement for `fs_native` on a node-local disk.

### 1.1 Why a separate adapter

The file tiers that can sit on the same DFS are `fs_native` and the NIXL store
adapters (LMCache dev: `fs/connector.cpp`, `fs_native_l2_adapter.py`,
`nixl_store_l2_adapter.py`, `nixl_store_agents/file_dynamic_nixl_store_agent.py`):

| | fs_native | nixl_store (pool mode) | nixl_store_dynamic | manifest_fs |
|---|---|---|---|---|
| Sharing between servers | any server reads any key: the path comes from the key | none: the index is in process memory and each start creates new files | as fs_native | each server owns one pool and reads the others through their manifests |
| Index and metadata | the directory is the index: `stat` per exists, create + rename per store, open + close per load | in-memory dict, lost on restart | the directory is the index, plus a NIXL file registration per object | in-memory index from tailing each pool's manifest; no metadata calls on store, load or lookup; survives restarts |
| Consistency | write-once files published by rename | one process | as fs_native | write-once segments published by a manifest record; every read validated (§5) |

In `fs_native` and `nixl_store_dynamic` the namespace is the index, so every
store, load and exists is a filesystem metadata call and cross-client
visibility follows the client's metadata caches. Avoiding that needs a second
on-disk format with its own index and validated reads: a second adapter
behind one name. `nixl_store`'s pool mode avoids per-key files but is a
single-process tier, and sharing it would tie a POSIX DFS tier to NIXL.

### 1.2 What it costs

| cost | size (one host, NFS 4.2 knfsd on tmpfs, 4 stores in flight; §12) |
|---|---|
| CRC on every store and load | the main client CPU cost: 83 to 90 % of the CPU difference to `fs_native` at 16 MiB objects, 64 to 73 % at 4 MiB; client CPU per GiB is 1.3 to 2.0x `fs_native`'s |
| Manifest polling | `N x (2 x min(N, 16) + 1)` small reads per `refresh_ms` over N servers |
| Whole-segment FIFO eviction | L2 token hit rate 0.1 to 1.8 points below per-object LRU, up to 3.6 with 8x larger segments (simulation, §7) |
| One synced 4 KiB manifest append per group commit | within noise on NFS 4.2 and GlusterFS |
| Copies | one per owner, no dedup |

## 2. LMCache integration

- `shared: true` on the outer `type: plugin` entry sets the tags to
  `(STORAGE, REMOTE)`; one shared plugin per fleet (every plugin reports the
  backend name `"plugin"`).
- The pool evicts by itself (§7): the adapter declares `max_capacity_bytes = 0`
  to LMCache, so no eviction controller drives it, and reports dropped keys
  with `_notify_keys_deleted`. `delete()` (coordinator or controller) removes
  own keys at once; their bytes stay until their segment drops.
- Each owner sees only its own loads as hits; remote hits are invisible to it.
  The same key may be stored in several pools.

## 3. Layout

```
<root>/pools/<id>/lock                  empty; the owner's fcntl lock (readers never open it)
<root>/pools/<id>/super                 two 4 KiB copies: version, seq, epoch, nonce, log name
<root>/pools/<id>/seg.<e>.<nonce>.<n>   segment files, preallocated, each byte range written once
<root>/pools/<id>/log.<e>.<nonce>.<n>   manifest: sealed 4 KiB blocks of PUT, DEL, DROP records
```

- `<e>` is the owner's epoch (previous + 1 at every start) and `<nonce>` a random
  63-bit number of that start, so no segment or log name is ever used twice,
  even by two owners of one pool that started at the same epoch.
- Object: one `pwritev(header 4 KiB, payload[:aligned], tail bounce)`. The
  header is sealed (CRC) and holds magic, key hash, segment, offset, length,
  layout fingerprint and the payload CRC, seeded with segment, offset and key.
- Every block another process reads ends with a CRC, so torn or unwritten
  (zero) blocks are invalid. A log block also carries the epoch and nonce of
  the start that wrote it and its block number; a start rewrites its log
  only by naming a new one in `super`, and an old log is never appended to
  after a failed append, so a block of another start or position is invalid.
- Segment size: `capacity / 128`, clamped to [64 MiB, 1 GiB], at least four
  objects of the size being stored and at most `capacity / (streams + 2)`.
  `streams` segments (one per I/O worker) are open for appends at once; objects
  go round-robin, because a server may serialize writes to one file (§12: a
  single open segment cost 28 % of store throughput on knfsd).

## 4. Store

1. Place each object of the batch at the next offset of the next open
   segment (under the pool lock; no allocator, no free list).
2. Compute the seeded payload CRC and write the object. A failed or short
   write **seals** its segment: nothing new is placed in it (objects already
   placed there still finish), the failed object is not published, and the
   segment counts only the bytes placed in it, so failed stores do not use
   up the capacity.
3. Append PUT records for the written objects and `fdatasync` the log, one
   append for every batch waiting (group commit).
4. Index the objects; the store is acknowledged.

Data is never synced: a reader that sees a PUT before the data landed reads
an invalid header or CRC (a miss, §5), and a power loss under a synced PUT
leaves a key whose first load fails and deletes it. A failed log append is
never followed by another append to that log (its next block may have
landed): commits try to start a new log, at most once a second, and fail
until one is written (§8); while that fails, stores fail before writing any
data. The log is preallocated to 8x its compacted start (at least 4096
blocks); an append that would pass it first writes a compacted log of the
live index under a new name and names it in `super`.

## 5. Validated read and why S holds

Accept a read only if it returns `alloc` bytes, the header equals the index
entry field by field, and the seeded payload CRC matches.

*Argument.* An entry names segment s, offset o and length n. The byte range
[o, o + 4 KiB + n) of s is written once, by the start that s's name carries,
before its PUT exists, and never again: placement only moves forward, a sealed
segment is never written, a restarted owner never appends to an old segment,
and names are never reused. So any version of those bytes a read can return is
either that object's bytes or bytes that were never a complete write of them:
zeros, a hole, a partial or late write, a reader-side stale cache, a stale
replica, corruption. Every one of those fails the header or the CRC unless a
2^-32 collision happens: CRC32 detects every error burst up to 32 bits, and a
larger one, such as a zeroed or torn block, passes with probability 2^-32 per
bad read. That bound holds for accidental damage only (§10: the CRC is not a
MAC). If s was dropped, the read fails (ENOENT, ESTALE) or
returns s's bytes through a held fd; a handle that came to refer to another
file would carry another segment's header. Hence S, with nothing assumed of
the filesystem's visibility, ordering or locking.

What validation costs is the CRC (§1.2). It is kept deliberately:
dropping it (and syncing data before the PUT instead) would make S depend on
an honest `fdatasync`, no reader-side caching and no stale replicas, which
GlusterFS with default volume options, AFR heal windows and lying device
flushes all violate; §11.

Own reads are validated the same way; an own object that fails with `short`,
`header` or `crc` is deleted (self-heal).

## 6. Readers

- **Discovery:** readers list `<root>/pools` on a separate thread every 10
  ticks; a pool is its directory. A pool directory an operator removes stays
  indexed until the reader restarts (its reads then miss).
- **At most 32 indexed pools:** the first 32 found other than the reader's
  own (by name at the first listing, then in the order they appear); later
  ones are counted (`peers_not_indexed`). A stopped pool keeps its slot and
  its objects stay readable until its segments go.
- **Refresh** (every `refresh_ms`, at most 16 peers per tick, round-robin):
  read `super`; if its `(epoch, seq)` is older than the newest followed (a late
  write of an older start), ignore it; if the log name changed, read the new
  log from block 0 into a fresh table and swap; else read the new blocks to the
  first invalid one and apply them (PUT adds; DEL removes the entry it names,
  so it cannot remove a later copy of the key; DROP removes the segment's keys
  and closes its fd, since an unlinked file holds space while open). A
  malformed valid block fails that peer until its owner writes a newer
  `super`. A pool directory removed and recreated under the same id is
  picked up by readers that get ESTALE (NFS) or restart; others keep missing
  its keys.
- **One refresh thread per peer.** The tick kicks up to 16 idle peers, waits
  for them at most `refresh_ms` and skips a peer whose last refresh has not
  returned, so a peer whose files block (a partitioned owner's caps, a hung
  `hard` mount) delays only itself.
- **Peer reads** run on their own executor (loads of own keys only never use
  it): a new read is refused (`busy`) while `max_reads - 1` reads (at least
  1) are in flight on its peer. One hung pool therefore leaves a thread for
  the others, but two hung pools, or `num_workers = 1`, can take every peer
  thread; own stores and own loads keep running either way. A load task
  holds own and peer keys together when any of its keys is a peer's, so a
  hung peer can delay the own keys of that task. A peer whose log fails to
  parse is closed: its keys miss and its segment fds are released until its
  `super` changes.
- Peer files are opened read-only (no write caps held by readers). The index
  stores one packed entry per key (about 170 bytes).

## 7. Eviction

- When a store needs a new segment that would take the pool above
  `capacity`, the oldest segment that is neither open nor being written is
  dropped first (one at a time): DROP is appended, the owner closes its fd
  and unlinks the file, and the dropped keys are reported to LMCache. The
  file is unlinked only if the DROP was published and no later start owns
  the pool (else a restart reclaims it). A drop happens before the new
  segment is written, so on a full filesystem a drop can still be followed
  by an ENOSPC store. If no
  segment can drop (all are in use by stores), the objects that do not fit
  fail the task; LMCache retries them later. A batch of keys that are all
  stored already drops nothing.
- A store reports its keys to LMCache before its segments can drop, and a
  drop reports its keys after DROP, so LMCache never sees a drop before the
  store of the same object. Deletes and self-heal are not ordered with a
  store of the same key that is between publish and its report: in that race
  a listener can count a deleted key as stored (or miss a re-stored one)
  until the next listing; loads are not affected, as they use the pool's
  index.
- This is FIFO at segment granularity, and hits do not keep an object. In a
  trace simulation of 4 servers with random routing (simulation script and
  results in the PR; Mooncake toolagent and conversation, Bailian traceA and
  coder; L2 capacity 5 to 40 % of the unique chunks), its L2 token hit rate
  was 0.1 to 1.8 points below per-object LRU with segments of 32 chunks, and
  up to 3.6 points below with segments of 256 chunks (fewer per pool). Copying objects hit since they
  were written forward before a drop brought it within -0.28 to +0.15 points
  at 60 or more segments per pool, at write amplification 1.03 to 1.12; it
  is left for a follow-up, as it adds a read and a nested store to every
  drop and races with deletes.
- Space: `capacity` counts whole segments, including the open ones and the
  bytes of deleted objects until their segment drops. A segment left with
  nothing published (failed writes) is removed when its last writer returns.
  An unlinked segment still open on a reader (a partitioned or stuck one)
  holds its space on the filesystem until that reader closes it or is
  evicted, so leave free space for `store bandwidth x eviction time of a
  lost client`.

## 8. Start, restart and failures

- **Start:** take the fcntl lock on `lock` without waiting (another live
  owner: `PoolBusyError`; no locks on the mount: a warning, as the lock is only
  for liveness), probe O_DIRECT (`MountRefusedError` if EINVAL), new epoch and
  nonce (above every epoch named on disk, also when both `super` copies are
  torn), replay the newest log by `(epoch, seq)` (PUT, DEL, DROP), keep
  entries whose segment file exists, write a compacted log and a `super`
  naming it (other logs are unlinked before it is written, so a full mount
  has room for it), unlink segments the log does not name. If the newest
  copy's log does not open, the older copy's log is replayed and nothing is
  removed, as the newer log may still appear. The lock is taken without
  waiting; the start's filesystem calls can still block on a hung mount.
- **kill -9:** the dead process's lock goes with it; the next start replays
  the synced log at once. Writes that never got a PUT are lost.
- **Node loss:** the dead client's lock stays until the filesystem expires it
  (the NFSv4 lease, a CephFS session timeout, a Lustre client eviction: tens
  of seconds to minutes); until then a start elsewhere fails with
  `PoolBusyError` and is retried by whatever restarts the server.
- **Power loss:** synced log records survive; unsynced data may not. A
  surviving PUT over lost data fails validation on its first load and is
  deleted. The pool directory is synced after a new log is created, before
  `super` names it; if the filesystem still loses that name, the next start
  finds no log and starts empty.
- **Two owners of one pool:** a second `OwnerPool` of the same directory in
  one process fails with `PoolBusyError` (fcntl locks never conflict within a
  process). Across clients whose fcntl locks do not reach each other:
  each writes its own segments and logs; readers follow whichever `super`
  is newer, and either may drop the other's segments. That costs misses and
  space, never wrong bytes (§5).
- **Zombie owner** (stopped, then resumed after another start took over): it
  appends to its own segments and old log, which readers no longer follow;
  its new objects are lost, not mixed. Until it sees the later epoch it may
  also drop segments the successor replayed (their keys then miss). Before
  it writes `super` it reads it, and if a later epoch is there it stops
  storing and dropping for good. That narrows but
  does not close the window: a successor that starts between the read and
  the write can have its `super` copy overwritten; readers and the next
  start then follow the zombie's log, which costs misses, never wrong bytes.
- **Hung peer pool:** only the reads of that pool fail (§6). A hang of the
  own pool's files blocks its stores. Adapter `close()` waits `CLOSE_WAIT_S`
  for stuck tasks, then raises; a store still writing keeps its segment's fd
  open until it returns and publishes nothing. A log write stuck past
  `CLOSE_LOG_WAIT_S` keeps the log and `super` fds, and with them the pool,
  until it returns: a new owner in the same process gets `PoolBusyError`
  until then. `close()` itself can still block in a filesystem call (closing
  an fd on a hung mount) after its wait expired.
- **Log errors:** after a failed append the log is never appended to again
  (its next block may have landed); each commit first tries to start a new
  log (at most once a second), and stores fail until one does (`log_error` in
  the status). A failure while writing `super` during a rotation leaves it
  unknown which log a restart follows, so the new log is kept and stores fail
  until a later rotation succeeds. After such a failure the owner rereads
  `super` and keeps only the log it names now. Each rotation keeps the
  previous log, as the other `super` copy names it: a start replays the
  newest copy whose log opens, so a newer copy that names a missing log
  falls back to the older one instead of starting empty.
- **Delete errors:** a DEL that cannot be written is logged; after a restart
  the key is back with its own valid bytes.
- **Concurrent stores of one key:** the first publishes it; the others leave
  it out and fail their task until then, so a store is never acknowledged
  before its object is published.

## 9. Filesystem requirements

1. O_DIRECT works on the mount (start fails otherwise) and nobody opens pool
   files with buffered I/O: a client page cache can hold stale pages that
   validation then rejects on every read, which costs hits.
2. A returned write becomes visible to other clients eventually, also through
   fds they hold open. Until then their reads miss (data) or they see the
   object later (log).
3. fcntl locks are only for liveness (one owner per pool); cluster-wide locks
   avoid the double-owner case of §8.

Nothing else is assumed for S. The README gives per-filesystem settings that
keep hits high (NFS `sync` exports and 4.x, GlusterFS volume options that
disable client caching, Lustre `flock`).

## 10. Limits and follow-ups

- **Weight updates (`clear()`):** not implemented. Under a weight update an
  old object is wrong KV even though it validates. The preferred fix is a
  weight version in the LMCache key (cache salt or model id per step), which
  needs no revocation; otherwise readers need a bounded-staleness view of a
  namespace generation (a freshness rule like the one this design removed).
- The CRC is 32-bit and not a MAC: anyone who can write `root` can inject
  KV that validates. One namespace per tenant. A 64-bit check would make a
  false accept 2^-64 at about 1.5x the CPU (§11).
- Hit feedback: remote hits do not keep an object across its segment's drop;
  a reader-appended hit record would recover the 2 to 3 points both owner-only
  designs lose against a global view (simulation).
- One model layout and one serde config per namespace (the layout
  fingerprint cannot see serde settings). More than 32 servers: one namespace
  per model or rack.
- Server-side state grows with segments: every reader may hold an fd per
  segment it read from (NFSv4 open state, CephFS caps). Segments are at least
  64 MiB for that reason.

## 11. Alternatives considered

- **Best-fit extents reused in place** (an earlier design of this plugin).
  Reusing a byte range makes every read a race with its reuse, so it needs a
  grace period before reuse, a reader freshness rule, held-fd visibility
  bounds for the manifest, writer fencing by lock, lease and epoch, a wait of
  half a lease before replaying after an unclean stop, and runtime checks of
  those filesystem properties. On the same host and bench its throughput and
  CPU were equal to this design's, and its object LRU was 0.1 to 1.8 points
  above segment FIFO (§7); it was dropped for its protocol, about 1.7x
  the code.
- **Drop the CRC, sync data before the PUT and delay first use by δ:**
  rejected, as S would then rest on filesystem behaviour that is commonly
  violated (§5).
- **Commit watermark in `super`:** unnecessary here; log blocks are
  write-once and sealed, and a stale manifest only delays hits.
- **crc32c instead of crc32:** 1.3 to 1.55x less CPU on aarch64, but a format
  change and, for zero-copy hashing of L1 buffers, a new LGPL dependency.
- **Native data plane:** with the CRC removed for measurement, the Python
  path's CPU was within 0.002 to 0.017 s/GiB of `fs_native`'s C++ path; the
  CRC (already native, ISA-L) is the cost, not Python.

## 12. Evidence

- Unit tests (`tests/manifest_fs`), including crash at each ordering step,
  simulated power loss, two owners, store/drop races with real threads, and
  hung-peer isolation; CI runs them and an e2e with one and two LMCache
  servers on a local filesystem.
- Throughput and CPU, one host, NFS 4.2 knfsd on tmpfs, 4 stores in flight,
  medians of 3 (this design vs the best-fit design): store 3.99 vs 3.79 GiB/s
  (4 MiB) and 4.44 vs 4.50 (16 MiB) at RTT 0; 2.14 vs 2.15 and 2.79 vs 2.82 at
  RTT 1 ms; loads and CPU per GiB equal within noise.
- Multi-client correctness on one host (four clients in network namespaces;
  Lustre with one server and four client VMs), run by hand with a harness
  kept outside this PR (a separate branch of the contributor's fork): see
  the PR for the per-filesystem table.
- Everything was measured on one host; multi-node behaviour is not measured.
