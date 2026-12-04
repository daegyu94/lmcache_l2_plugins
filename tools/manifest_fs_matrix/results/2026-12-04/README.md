# manifest_fs results, 2026-12-01 to 2026-12-04 (4-node cluster)

Four aarch64 client nodes (client1-4) and three storage servers (server1-3) running pNFS (flex files),
CephFS and GlusterFS. Objects 4-32 MiB, 128 MiB batches unless stated. Raw output of every run is in
`logs/`; each section below names the script and the log it comes from. These notes are the working record:
every run is listed, favourable or not.

## Where each number in the blog draft comes from

| Blog claim | Section below | Log(s) |
|---|---|---|
| Crafted corruptions: 400/400 accepted by a single check, all caught with both | 2026-12-03 PR A branch notes (crafted) | `pravalidate*.log` |
| Crash injection: 120 kills, 0 lost or wrong, restart 0.7-0.8 s, visibility 1.0-1.6 s | cluster crash injection | `crash_{py,rs}_{pnfs,ceph}.log` |
| Recovery up to 1 TiB pools | recovery vs pool size | `poolcap.log`, `recsize*.log` |
| Store-fraction sweep, 46 of 48 cases | store-fraction sweep (8/16 MiB) and (4/32 MiB) | `fracsweep.log`, `fracsweep2.log` |
| Same-offered-load latency | open-loop load latency | `openloop.log`, `openloop_gl.log` |
| Closed-loop load latency diagnosis, io_threads A/B | load latency diagnosis | `loadlat.log` |
| Python GC pauses, Rust tail | PR A branch notes (GC) | `gcsweep.log`, `rsab.log` |
| Replay lookups and request latency | PR A branch notes (replay) | `../2026-12-01-1x4/` and earlier logs |

Earlier numbers (corruption injection totals, file-per-key cost, FIFO vs LRU) come from the runs in
`../2026-11-30-2x2/` and `../2026-12-01-1x4/`.

## 2026-12-03: fs_native fails stores on CephFS for objects that are multiples of 4 MiB (LMCache bug)

chunksweep (merged 9cd404b, 4 hosts) CephFS replay: fs_native hit 0.39 at 8 MiB and 32 MiB objects
(nixl_store_dynamic and manifest_fs 0.97), with hundreds of "Store task ... failed" per server and no
reason logged. Cause, in LMCache `csrc/storage_backends/fs/connector.cpp` `try_enable_odirect`: with
`use_odirect`, fs_native takes `statvfs` `f_bsize` as the O_DIRECT alignment. CephFS reports 4 MiB (the
object size, a preferred I/O size, not an alignment requirement). A length that is a multiple of 4 MiB from an
L1 buffer that is not 4 MiB aligned throws "O_DIRECT buffer address is not aligned to filesystem block
size", and the store fails. Other lengths silently run buffered (CephFS 2 MiB: fs_native loads of 117 GiB/s
## 2026-12-03: fs_native fails stores on CephFS for objects that are multiples of 4 MiB (LMCache bug)

chunksweep (merged 9cd404b, 4 hosts) CephFS replay: fs_native hit 0.39 at 8 MiB and 32 MiB objects
(nixl_store_dynamic and manifest_fs 0.97), with hundreds of "Store task ... failed" per server and no
reason logged. Cause, in LMCache `csrc/storage_backends/fs/connector.cpp` `try_enable_odirect`: with
`use_odirect`, fs_native takes `statvfs` `f_bsize` as the O_DIRECT alignment. CephFS reports 4 MiB (the
object size, a preferred I/O size, not an alignment requirement). A length that is a multiple of 4 MiB from an
L1 buffer that is not 4 MiB aligned throws "O_DIRECT buffer address is not aligned to filesystem block
size", and the store fails. Other lengths silently run buffered (CephFS 2 MiB: fs_native loads of 117 GiB/s
in ratio.py are page-cache hits, not comparable to O_DIRECT adapters). pNFS (f_bsize 1 MiB) and GlusterFS
are not affected in these runs.

- Harness: CephFS fs_native replay rerun buffered (`fs_native_buf`, fs_native's default) by cmbuf.sh after
  chunkmore; report both.
- Upstream candidate (LMCache, after user approval): use the logical block size (or 4 KiB) for O_DIRECT
  alignment, or fall back to buffered instead of failing the store; log the exception text.

## 2026-12-03: PR #14 on aarch64; RETRIEVE slowness

- PR #14 (8372d36) builds on aarch64 (build-host, Ubuntu 24.04, glibc 2.39) with its pinned Rust 1.100.1
  and maturin 1.16.0: `cargo fmt --check`, clippy `-D warnings`, `cargo test` (16 passed), wheel
  `lmcache_manifest_fs_native-0.1.0-cp311-abi3-manylinux_2_34_aarch64.whl`, pytest tests/manifest_fs
  301 passed (LMCache 0.5.7rc5.dev3). So the x86_64-only wheel is CI packaging, not code. Wheel installed
  in the client1-4 venv for pr14ab.sh.
- RETRIEVE: server-side "Retrieved N tokens in" (L1 -> client copy, no L2), pNFS PR-config replay:
  p50/p90 fs_native 16/42 ms, nixl_store_dynamic 14/30, manifest_fs 31/63; "Stored" 11 / 10 / 19 ms. The
  server does its own work slower with manifest_fs loaded, so the plugin's threads compete for the GIL or
  CPU. Microbenchmark: xxh3_128, zlib and isal crc32 on 4 MiB release the GIL (main-thread work 4.1-4.4 ms
  vs 4.1 idle); pure-Python background threads slow it 5x. Next: py-spy (all threads and --gil) on server 1
  in the PR-config replay (profretrieve.sh), and the PR #14 Rust engine's server timings from pr14ab.sh.

## 2026-12-03: PR A branch (manifest-fs/python-fixes, worktree mfs-pr-a, on upstream main 9cd404b)

Six commits, all signed off: 97c557f, 0669918, 97fb035 (earlier) and
- 9e4726b bound the size of each log read: read_blocks doubled without a bound; a read past 0x7ffff000
  bytes returns short and ended the replay, so a restart with a log larger than 2 GiB lost the entries past
  it (log cap 8x the compacted log: about 6M keys). Cap 8 MiB per read.
- c0059f0 report index changes in the order they happen: a delete or self-heal between a store's publish
  and its on_stored was reported first; LMCache's accounting clamps the deletion at zero, then counts the
  store (usage overcount, listener keeps a deleted key). Changes queue under _lock as they happen and
  _report() drains them in order (RLock; callbacks run under it, as on_dropped ran under _evict_lock). New
  on_deleted. Adapter test reproduces the overcount on the old code. LMCache check: eviction controller
  calls adapter.delete outside its policy lock, listeners only take their own lock: no deadlock path.
- d6fe016 use room another store gives back before evicting: eviction rechecked only dropped_segments;
  a failed batch that sealed its segment or removed its empty segment gave room back and the store still
  dropped a published segment. _freed counts every decrease of the segments' total size. Test reproduces
  the needless drop on the old code.
- Design doc section 7 updated. ruff check, ruff format, isort clean. tests/manifest_fs 263 passed
  (build-host, LMCache 0.5.7rc5.dev3). Per-commit test run and an independent review are running.
- Same defects exist in PR #14's Rust engine (pool.rs): point to these commits in the #14 review.
- Independent review (subagent, 2026-12-03 15:30) of the 6 commits. Accepted and fixed:
  (1) a store in flight when set_backend_identity runs was counted twice (announcement snapshot vs the
  store's later report; reproduced 16384 vs 8192 bytes): pool.announce() takes the snapshot in place of
  the unreported changes, under the reporter's lock; (2) commit 2 made Super.decode raise PoolCorruptError,
  which the pool's commit, switch and prune paths (except OSError) did not catch: a foreign super before a
  DROP raised out of store and left batches undone; pool._read_super() turns it into EIO (commit fails
  closed, nothing removed); (4b) a raising callback now surfaces in whichever thread reports: logged
  instead. Each with a test that fails on the code before it. Not changed (hypothetical, no LMCache
  listener calls back into the adapter): reentrant _report delivering later events to later listeners
  first; a listener calling store from another thread while _drop reports under _evict_lock.
  Branch now 97c557f 1e1523a c8e8489 28aa041 a8ce636 9ac6d9b; 266 tests pass; lint clean.
- RETRIEVE update (2026-12-03 16:00): the GIL hypothesis is refuted. PR #14's Rust engine (few Python
  threads) shows the same server "Retrieved" p50 as the Python engine (pNFS PR-config replay: py 30-31 ms,
  rs 34-36 ms; Stored 19-20 both). py-spy samples were unusable (two concurrent samplers dropped most).
  "Retrieved N tokens in" spans prepare_retrieve to the client's commit_retrieve (a round trip), and
  LMCache's default --max-workers 1 runs STORE and RETRIEVE of a server on one thread. New hypothesis:
  manifest_fs's fast lookups (7 vs 55 ms) let more requests reach that thread at once, so RETRIEVE queues
  (request p50 equal across adapters). Test queued: workers.sh, PR-config replay at --max-workers 1 vs 4,
  fs_native and manifest_fs, two blocks (replay.py gained --max-workers, default 1 = before).
- PR #14 (8372d36) against PR A, static check 2026-12-03: none of PR A's six fixes is in #14.
  commit 1 (super before DROP): commit_locked checks only the in-memory superseded flag, super is read
  only in rotate (pool.rs ~1874). commit 2 (fail closed): Super::decode accepts any log name, no PUT
  length/offset/key-hash checks in format.rs. commit 3 (identity once): adapter.py has no _notify_keys_*
  gates; set_backend_identity announces then later reports count again. (a) read doubling, (b) delete
  notified directly by adapter.delete and the per-task `deleted` callback, (c) evict recheck by drop count
  only: as in 9cd404b. Plan: after PR A merges, #14 rebases; PR A's tests (Python, through native.py) list
  what the engine must change. Also: aarch64 wheel in CI; minor O_DIRECT prefix and BLOCK=4096 notes.
- 2026-12-03 16:30: commit 7 added (now 9b1d604) "do nothing with L1 buffers LMCache may have reused":
  task deadline = submit + max_task_age_s (240 s; L1 read TTL 300 for stores, write TTL 600 for loads).
  Reproduced on the old code (a store past the TTL published, a load wrote L1). Review round 2 found the
  first version still evicted and wrote for an expired store, checked loads before a blocking open and
  further peer reads, and accepted NaN: all fixed with tests that fail on the earlier version. Doc §10
  names what no deadline covers (single blocked syscall; LMCache freeing buffers early on prefetch abort
  or store-controller close). 274 tests pass, lint clean. Round 3 review running. Cluster validation
  (pravalidate.sh) runs on 3700942 (pre-review commit 7): rerun scenarios on the final head before push.
  Left out of PR A by the user's rule (only confirmed manifest_fs bugs): own-index GC pause (perf; GC sweep
  py vs rs queued: gcsweep.sh), register_listener replay duplicate (no LMCache trigger), short read mid-log,
  DROP TOCTOU (documented).
- 2026-12-03 16:30: review rounds 3 and 4 on commit 7. Round 3 (no correctness bug): seal segments an
  expired store placed into (else a hole-only segment held capacity until FIFO reached it; reproduced),
  re-check after waiting for a write slot, expired_stores counter, doc nits: applied. Round 4: no bug;
  commit message wording fixed. Head e07e629 (7 commits). 275 tests, lint clean. Cluster: pravalidate
  (pnfs, ceph) on 3700942, then pravalidate2 (pnfs, final e07e629), before push.
- 2026-12-03 18:00 cluster: pravalidate2 on the final head e07e629: scenarios (probe,1,2,3,5,6,6l,7,7b,ops)
  and MP servers pass on pNFS and CephFS. (pravalidate on 3700942 also listed 5b and 7c by mistake: 5b
  fills the filesystem's free space, 7c needs the single-host NFS export; neither fits this cluster.
  5b left ~850 GB on pNFS and ~600 GiB on CephFS, removed by pnfsmirror.sh / cephr1.sh before use.)
- RETRIEVE, worker test: --max-workers 4 does not close the gap (server log confirms 4 slots). pNFS PR
  config, p50 ms (lookup / retrieve / request): fs_native 55.7-55.8 / 28.5-33.1 / 99.7-106.2, manifest_fs
  6.7-7.3 / 47.5-51.2 / 97.3-100.9; req/s 69.7-72.1 vs 74.6-77.0. Request time is the same: the 50 ms
  manifest_fs saves in lookup reappears in retrieve and store. Next: client threads 2 vs 8
  (clients.sh), to test whether the replay client is the bound.
- GC sweep (gcsweep.sh, pNFS, 64 KiB objects, 4 pools filling at once; capsweep; one run each):
  entries/pool | store p50 / p99 / max ms | fill s | restart to all visible s
  py 262k: 13.2 / 138.4 / 274.8 | 34.9 | 4.39    rs 262k: 14.1 / 23.0 / 122.4 | 29.3 | 1.71
  py 1.05M: 13.1 / 63.8 / 894.4 | 136.5 | 15.9   rs 1.05M: 13.9 / 21.4 / 131.2 | 114.4 | 2.89
  Index B/entry (own + 3 peers): py 387 / 322, rs 435 / 263. Lookup p50 0.2-0.4 ms both. The Python
  engine's tail grows with the index (max 0.9 s at 1M) as CPython's full collections predict; not yet
  attributed by a gc callback timer (do that before claiming it in public).
- 18:10 glr1.sh (GlusterFS replica 1) produced nothing: l2_agent.py with the new prep(mix=...) had been
  copied to client1 only; agents on client2-4 refused the argument. Volume create/delete worked. Harness now
  rsynced to client2-4 (md5 equal). mix5 pNFS started just before the sync: check its first cells. glr1
  rerun queued after clients.sh. Lesson: sync tools/ to all four hosts after every harness change.
- 18:50 pNFS mirroring (default_mirror_count 2, placement_policy_enabled) did not mirror: a new 64 MiB
  file landed on server1 only (MDS log: "placement_policy=rr (dispatcher active)"). MDS config restored
  (mirror keys 0, active). Retry queued with prealloc_pool_size = 0 (pre-allocated single-DS placements
  suspected). CephFS size 1 refused (EPERM: mon_allow_pool_size_one set at mon scope); restored at once
  (size 2, min_size 1, HEALTH_OK; config dump keeps an explicit mon=false, the default). Retry queued
  with the global scope. Orphans after removing 5b's leftover: 50 / 47 (baseline 5 / 8), DS use back to
  6%: GC still draining or real; recheck. CephFS mix5 unusable (NIXL refuses 2 MiB at 4 MiB alignment;
  fs_native 2 MiB buffered): rerun as 4/8/16/32 MiB (mix4ceph.sh).
- GC attribution (gc_local.py on build-host: 4 pools in 4 processes on one local root, 64 KiB objects,
  gc.callbacks timing in the agent). Per process, ranges over the 4:
  py 262k: store p50/p99/max 13.8-13.9 / 118-120 / 266-309 ms; gen2 25-26 collections, max 244-262 ms,
    total 3.5-3.8 s of 34 s (10-11 %); pauses > 100 ms 17-20.
  rs 262k: 9.0 / 41 / 64-73 ms; gen2 0.
  py 1.05M: 28.2-28.3 / 55-56 / 818-911 ms; gen2 42-44, max 782-868 ms, total 13.4-14.6 s of 259 s;
    > 100 ms 37-39.
  rs 1.05M: 28.5 / 48 / 142-154 ms; gen2 0.
  The Python engine's store max tracks its longest gen2 collection (911 vs 868 ms); the Rust engine
  triggers no gen2 collection. Fill time rs 7-24 % shorter.
- 2026-12-03 19:30 decision (user): no separate upstream PR for the Python fixes. The PR #14 comment links
  the Python fixes (fork manifest-fs/python-fixes-v2, e07e629) and a Rust port on #14's head (fork
  branch manifest-fs/rust-swap-fixes, worktree $SRC/mfs-pr14-fixes; porting by a
  subagent, then independent review, then push). Comment only after the user approves the draft.
  Codex could not review the Python diff: refused twice as "cybersecurity risk" (fault injection and
  malformed-super tests in the diff); four independent reviews stand instead.
- RETRIEVE resolved: saturation. Client threads per server 2 vs 8 (pNFS PR config, 2 blocks): at 2,
  manifest_fs lookup 6 / retrieve 24 / request 48 ms, 30.4 req/s vs fs_native 57 / 29-30 / 101-103 ms,
  19.1-19.5 req/s; at 8 both saturate near 70-76 req/s and manifest_fs's saved lookup time turns into
  queueing in retrieve. Use the unsaturated numbers for latency claims.
- GlusterFS replica 1 (temporary distribute volume lmc1, same 4 NVMe brick filesystems; deleted, brick
  dirs removed, lmc untouched) vs replica 2 + arbiter (chunksweep/chunkmore), GiB/s store+load, 2 blocks:
  store-only 2 MiB: fs_native 0.57 -> 0.67, nixl 0.35 -> 0.39, manifest_fs 3.5-3.8 -> 6.4-6.7
  store-only 8 MiB: 1.4 -> 1.4, 0.75-0.78 -> 0.83-0.84, 3.7 -> 4.8-7.0
  store-only 16 MiB: 2.1 -> 2.7, 1.0 -> 1.1, 3.6-3.7 -> 5.6-6.2
  50 % 2 MiB: 1.1 -> 1.2-1.3, 0.5 -> 0.6-0.65, 4.2-4.9 -> 6.4-7.9
  Without replication the per-key adapters barely gain (their limit is per-file metadata, replica or
  not); manifest_fs gains up to ~1.9x (replication's doubled data transfer). So the advantage grows
  without replication (2 MiB store-only ~6x -> ~10x): not "replication amplifies metadata cost".
- pNFS mirroring root cause (Lattice, not ours): an OPEN(create) compound followed by LAYOUTGET takes the
  "fused create" path (src/mds/compound_data_io.c op_open, when cd->prealloc and the RonDB catalogue
  support ns_create_with_layout), which pops a pre-allocated single-DS placement and ignores
  default_mirror_count; prealloc stays active even at prealloc_pool_size = 0. A second LAYOUTGET
  placement path (compound_layout.c ~2175) hardcodes 1/1. Patched copy (skip the fused create when
  mirror or stripe count > 1; honour the config on the second path) built apart in
  server3:~/workspace/user/pnfs-lattice-mirror/build-mirror; the original tree, build, /etc and
  systemd untouched. pnfsmirror3.sh runs it in place of the stopped service for the test and restores
  the service on exit. Candidate upstream report to PEAK-AIO/pnfs-lattice (user approval first).
- 20:07 patched Lattice MDS (skip fused create when mirror > 1) crashed on the first mirrored create:
  glibc "malloc(): invalid size (unsorted)" (heap corruption) in the mirror placement/layout path. The
  client's write hung on the hard mount until the stock service was restarted (then completed, single DS).
  Service active; test exited NOT_MIRRORED. So Lattice's two-mirror path is not usable in this build:
  two placement bugs plus a heap corruption. Next step if wanted: ASAN build of the patched copy.
- 20:08 CephFS size 1 applied (mon setting needs `ceph tell mon.* config set`; config DB alone is not
  applied by the running mons, and an explicit mon=false overrides global). Measuring.
- CephFS replica 1 (cephfs_data size 1; restored: size 2, min_size 1, config entry removed, running mons
  false, HEALTH_OK). GiB/s store+load, 2 blocks, r2 -> r1:
  store-only 8 MiB: fs_native 2.2 -> 2.9-4.2, nixl 0.87 -> 1.2, manifest_fs 3.0 -> 6.7
  store-only 16 MiB: 2.3 -> 4.8, 0.96 -> 1.43, 2.8 -> 6.7;  50 % 16 MiB: 3.8-4.0 -> 7.2, 1.7 -> 2.4-2.5, 4.6-4.8 -> 9.1-9.2
  2 MiB: nixl refuses 2 MiB at CephFS's 4 MiB alignment, fs_native runs buffered (page cache): manifest_fs
  store-only 2.9 -> 6.7.
  Unlike GlusterFS, on CephFS fs_native also gains from no replication (per-file cost is lower there);
  manifest_fs gains more (~2.2-2.4x), so its lead grows: 8 MiB 1.4x -> 1.6-2.3x, 16 MiB 1.2x -> 1.4x.
- 2026-12-03 21:00 plan (user OK): after the nixl_store pool sweep (4/8/16/32 MiB; 2 MiB dropped: rare
  at LMCache's chunk sizes and CephFS's 4 MiB alignment breaks the baselines), in order:
  1. rsab.sh: fixed Python (python-fixes-v2) vs fixed Rust (rust-swap-fixes) engines: scenarios + MP on
     Rust, store/load mix by size, 16 in flight, replay at 2 and 8 client threads; 2 blocks alternating.
  2. recsweep.sh (user idea): recovery by entries (16 KiB objects, 64k-4M per pool), log size, idle
     manifest-following cost (capsweep gained --idle-s, log_mib, agent cpu_s); both engines.
  3. bit-error injection sweep (user idea): flips, bursts, zeroed blocks, truncation, foreign object,
     stale version; manifest_fs must return no wrong KV; fs_native / nixl as controls (no checksums).
  4. crash injection (kill -9 during stores, restart, verify).
  Manifest overhead under load: from existing srvstats (metadata ops per GiB by adapter).
- 2026-12-03 21:30 Rust fixes pushed to fork manifest-fs/rust-swap-fixes (3d5c9e9; via SSH: the HTTPS
  token lacks `workflow` scope and #14's commits touch .github/workflows). Reviews: full review (no engine
  bug; 3 findings applied: fuzz accept-path coverage restored, lock-order note, RLockGuard !Send), delta
  review clean. Fresh build of 3d5c9e9: 319 passed (build-host venv now has this wheel; wheel md5
  491b7aac4990 at build-host:~/workspace/pr14-final-wheels). PR #14 comment draft:
  scratchpad/pr14-comment.md, awaiting user approval.
- Checksum speed on aarch64 (build-host, 48 B identity + 4 MiB payload, as the engines hash):
  CRC32 crc32fast 75.6 vs isal 35.7 GiB/s; XXH3-128 streaming twox-hash 31.8 vs C xxhash 49.4 GiB/s
  (twox-hash oneshot 49.2: the streaming path is the slow one). Total check cost ~0.045 (rs) vs ~0.048
  (py) s/GiB, so checksums do not explain #14's higher CPU on CephFS stores-only. Our own connector had
  switched xxhash-rust -> twox-hash (dfa4346); C bindings were left as an option, never adopted. Offered
  to #14 as an option (xxhash-sys, ~0.011 s/GiB).
- 2026-12-03 22:00 PR #14 comment posted (user approved; mentions @DongDongJu):
  https://github.com/LMCache/lmcache_l2_plugins/pull/14#issuecomment-7378061357
  Visible: summary, 7 defects with fixes, both fork branches, 4 decision points, question on how to take
  them. Collapsed: aarch64 build, measurements (unfixed 9cd404b vs 8372d36, checksum speeds, GC table).
- Bit-error sweep (build-host local NVMe, 8 MiB objects, biterr.py): fs_native 1470 injections -> 1260
  corrupted loads returned as hits (bit flip, 3-bit, 32-bit burst, 4 KiB zeroed, foreign object,
  rollback: 210/210 each), 210 misses (truncation only). manifest_fs (1002/kind) and crashinj (30 kills)
  running; NIXL adapters to run on the cluster (no NIXL on build-host). Smoke: manifest_fs 84/84 detected,
  self-healed (CRC+XXH3 both 72, length 12).
- Bit-error sweep 8 MiB done (build-host): fs_native 1470 injections -> 1260 wrong as hits (all kinds but
  truncation), 210 misses. manifest_fs 6108 injections -> 0 wrong, 6108 misses, all self-healed; checks:
  CRC+XXH3 both 6012, length 96 (truncation of the last object per segment), CRC only 0, XXH3 only 0.
  Next (user): fewer cases; crafted CRC-preserving and XXH3-preserving corruptions to show each check's
  weakness alone and that both together catch them; manifest_fs only, 4/8/16/32 MiB, 100 per cell.
- Crash injection (build-host local, manifest_fs Python, sync_log on): 30 kill -9 iterations during stores
  (8 threads), 78,310 acknowledged stores (19.2 GiB): 0 wrong bytes (owner after restart, ~200k background
  reads by 2 reader processes through every kill, final full read); 0 acknowledged stores lost;
  unacked_served 100 (kills caught stores in progress; those entries were published and loaded correctly);
  restart p50 1.16 s (max 1.38); readers catch up on old keys p50 1.24 s (max 2.97); first new store
  visible to a reader p50 0.055 s.
- Crafted corruptions (build-host, manifest_fs, 4/8/16/32 MiB, 100 per size and kind, crafted.py):
  CRC-preserving (1-3 flips + GF(2) fixup in 64 B): CRC-only accepts 400/400, XXH3-only 0, plugin 0 wrong.
  XXH3-preserving (design doc §5 cancellation: two lanes with low 32 bits = secret, opposite flips of one
  high bit, same block; works for XXH3-128): XXH3-only accepts 400/400, CRC-only 0, plugin 0 wrong.
  Random bit and foreign object: both checks catch all. Plugin total 1600 -> 0 wrong, 1600 misses,
  1600 self-healed. Note: M is 64 bytes (format._SEED), not 48.
- Latency breakdown, local (build-host ext4 NVMe, merged Python, 128 MiB batches, 40 batches):
  1 writer: batch p50 19.6-23.1 ms (4-32 MiB); manifest commit 4.0-5.1 ms (20-22 %), of which fdatasync
  3.6-4.5 ms and record encode + pwrite 0.4-0.5 ms; load per object: lookup 1-3 us, read+checks 0.8-7.7 ms
  (checks 0.25-2.8 ms, about a third). 4 writers: throughput fell to 1.7-2.5 GiB/s and fdatasync rose to
  20-55 ms with 0.55-0.86 commits per batch (group commit working); likely ext4: fdatasync on the log
  commits the journal with the segments' unwritten-extent conversions from concurrent O_DIRECT writes.
  Treat the 4-writer local numbers as an ext4 artifact; the cluster breakdown (bdclus.sh) decides.
- 4 KiB-object local recovery sweep stopped at the user's request (unrealistic). Recovery numbers come
  from realistic runs only: cluster capsweep (1 MiB objects, 8k and 131k entries per pool) and the GC
  sweep (64 KiB, 262k and 1.05M entries), and crash injection (256 KiB objects).
- nixl_store pool sweep done (4/8/16/32 MiB, read-own, 2 blocks, 216 cells, 0 failed). Internal numbers
  (blog: trade-offs only, no numbers): pNFS pool stores 7-20 % faster than manifest_fs; CephFS pool
  stores 0.9-1.9 GiB/s at >= 8 MiB vs manifest_fs 2.7-2.9; GlusterFS manifest_fs leads at every size
  (store-only 3.4-3.8 vs pool 1.3-1.7 and fs_native 1.0-2.6); pool loads slower on GlusterFS at >= 16 MiB.
- rsab (fixed Python e07e629 vs fixed Rust 3d5c9e9), pNFS: Rust scenarios + MP pass (pNFS, CephFS so far).
  Throughput within ~5 % (stores at 4/8 MiB Rust ~4 % lower, 32 MiB ~4 % higher; loads equal or Rust
  higher). Replay 2 threads: rs 32.0-32.2 vs py 30.1-30.3 req/s, request p50 47 vs 49 ms; 8 threads equal.

## 2026-12-04 overnight chain results

**rsab (fixed Python e07e629 vs fixed Rust 3d5c9e9), 2 blocks alternating.**
- Scenarios probe,1,2,3,5,6,7,7b,ops and MP test: pass on pNFS, CephFS, GlusterFS with the fixed Rust engine.
- Throughput (store+load GiB/s, 8-32 MiB, 0/50/100 % stores, 16 in flight): Rust/Python 0.95-1.06 in every cell.
- Replay req/s: pNFS t2 30.2 vs 32.1, t8 75.8 vs 75.6; CephFS t2 29.0 vs 29.1, t8 74.2 vs 73.2; GlusterFS t2 29.3 vs 29.4, t8 74.3 vs 75.0 (py vs rs).

**poolcap (pNFS, 8/16 MiB).**
- Cross-server hits: manifest_fs 1.0, fs_native 1.0, nixl_store pool 0.22-0.26 (own 1.0, other servers 0.0).
- After restart: manifest_fs and fs_native 64/64 (32/32) hits, 0 wrong; nixl_store pool 0 hits (map is in memory). Reopen: manifest_fs ~1.0 s, nixl_store pool ~6 s.
- Stores with 50 % mix: nixl_store pool stores faster (6.5 vs 5.2 GiB/s) but loads collapse to 1.4-1.7 GiB/s because 3/4 of keys miss.

**bdclus (merged Python, one pool on node 1, 128 MiB batches).**
- 1 writer: manifest commit share of store batch 1.4-1.6 % pNFS, 1.8-3.2 % CephFS, 1.9-3.0 % GlusterFS.
- 4 writers: share rises (pNFS 7-41 %, CephFS 3-12 %, GlusterFS 2-3 %) because batches queue behind the shared commit; throughput still rises (pNFS 2.0-2.9 to 3.3-3.6 GiB/s).
- Load: lookup 2-5 µs; checks 0.23-0.43 ms (4 MiB) to 2.6-3.3 ms (32 MiB).
- Blog: single-writer share stated; multi-writer queueing in limits, no number.

## 2026-12-04 cluster crash injection (8 MiB objects, 30 kill -9 each, sync_log on, pool 256 GiB, no eviction)
| engine | FS | acked (GiB) | lost | wrong (owner/readers/final) | restart p50/max s | reader catch-up old p50/max s |
|---|---|---|---|---|---|---|
| fixed Python e07e629 | pNFS | 2230 (17.4) | 0 | 0/0/0 | 0.79/0.83 | 1.29/2.02 |
| fixed Python e07e629 | CephFS | 1418 (11.1) | 0 | 0/0/0 | 0.70/0.77 | 1.64/2.88 |
| fixed Rust 3d5c9e9 | pNFS | 2250 (17.6) | 0 | 0/0/0 | 0.76/0.80 | 1.22/2.23 |
| fixed Rust 3d5c9e9 | CephFS | 1382 (10.8) | 0 | 0/0/0 | 0.71/0.76 | 1.00/2.73 |
- unacked_served (published, killed before driver logged ack; bytes verified): 0/12/0/4. Reader "absent" ~0.4-0.6 % = catch-up lag, not errors.

## 2026-12-04 recovery vs pool size (pNFS, 8 MiB objects, 4 pools filling at once, fixed engines)
| GiB/pool (entries) | engine | reopen s | restart to all 4 pools visible s | log MiB | idle follow CPU % | missing |
|---|---|---|---|---|---|---|
| 256 (32k) | py | 1.28 | 1.89 | 16 | 0.76 | 0 |
| 256 (32k) | rs | 1.22 | 1.54 | 16 | 0.49 | 0 |
| 512 (64k) | py | 1.56 | 2.26 | 88.5 | 0.75 | 0 |
| 512 (64k) | rs | 1.18 | 1.45 | 88.5 | 0.51 | 0 |
| 1024 (128k) | py | 2.05 | 3.58 | 88 | 0.75 | 0 |
| 1024 (128k) | rs | 1.40 | 1.68 | 88.5 | 0.44 | 0 |
- 1024 first failed on both engines: EMFILE. The owner keeps one fd per own segment (1.25 TiB / 1 GiB segments
  > 1024), and the harness agent ran with soft nofile 1024. Rerun with LMC_NOFILE=65536 passed. No corruption:
  the failed segment was sealed and the store failed. Action: document RLIMIT_NOFILE (segments + peer segments)
  in the README; candidate follow-up: bounded fd cache or raise the soft limit at open.

## 2026-12-04 store-fraction sweep 20-80 % (merged Python, 15 s, 2 blocks; mean of blocks)
| FS | size | store % | GiB/s mfs / native / nixl_dyn | store p50 ms | load p50 ms |
|---|---|---|---|---|---|
| pnfs | 8m | 20 | 16.2 / 14.0 / 9.6 | 116 / 199 / 161 | 46 / 36 / 69 |
| pnfs | 8m | 40 | 12.5 / 9.1 / 6.9 | 128 / 224 / 175 | 44 / 34 / 82 |
| pnfs | 8m | 60 | 9.5 / 6.7 / 5.3 | 139 / 231 / 218 | 43 / 34 / 157 |
| pnfs | 8m | 80 | 7.5 / 5.2 / 4.3 | 148 / 230 / 260 | 44 / 34 / 191 |
| pnfs | 16m | 20 | 15.8 / 15.5 / 14.7 | 122 / 147 / 105 | 46 / 41 / 49 |
| pnfs | 16m | 40 | 12.1 / 10.8 / 10.4 | 133 / 173 / 126 | 44 / 37 / 57 |
| pnfs | 16m | 60 | 9.0 / 7.8 / 7.8 | 150 / 193 / 148 | 44 / 36 / 91 |
| pnfs | 16m | 80 | 7.0 / 5.9 / 6.0 | 162 / 200 / 183 | 46 / 36 / 121 |
| ceph | 8m | 20 | 7.4 / 6.3 / 3.0 | 327 / 535 / 676 | 72 / 53 / 74 |
| ceph | 8m | 40 | 5.5 / 4.4 / 1.9 | 342 / 506 / 644 | 69 / 49 / 358 |
| ceph | 8m | 60 | 4.1 / 3.0 / 1.4 | 346 / 500 / 661 | 66 / 48 / 660 |
| ceph | 8m | 80 | 3.4 / 2.5 / 1.0 | 322 / 486 / 1172 | 67 / 49 / 996 |
| ceph | 16m | 20 | 7.4 / 6.5 / 3.2 | 298 / 435 / 636 | 86 / 73 / 69 |
| ceph | 16m | 40 | 5.3 / 4.6 / 2.1 | 331 / 456 / 598 | 81 / 67 / 336 |
| ceph | 16m | 60 | 4.1 / 3.4 / 1.5 | 334 / 459 / 588 | 82 / 67 / 609 |
| ceph | 16m | 80 | 3.3 / 2.7 / 1.1 | 350 / 453 / 1075 | 78 / 64 / 913 |
| gluster | 8m | 20 | 7.0 / 4.5 / 1.8 | 240 / 663 / 798 | 114 / 106 / 333 |
| gluster | 8m | 40 | 5.5 / 3.0 / 1.4 | 251 / 696 / 791 | 128 / 108 / 359 |
| gluster | 8m | 60 | 4.7 / 2.2 / 1.0 | 259 / 703 / 975 | 131 / 110 / 1017 |
| gluster | 8m | 80 | 4.2 / 1.7 / 0.8 | 261 / 729 / 1396 | 130 / 122 / 1727 |
| gluster | 16m | 20 | 6.1 / 5.2 / 2.1 | 231 / 436 / 612 | 135 / 126 / 351 |
| gluster | 16m | 40 | 5.1 / 3.9 / 1.7 | 244 / 441 / 612 | 156 / 137 / 459 |
| gluster | 16m | 60 | 4.6 / 3.1 / 1.4 | 246 / 445 / 657 | 176 / 145 / 766 |
| gluster | 16m | 80 | 4.1 / 2.5 / 1.2 | 256 / 466 / 981 | 190 / 162 / 1038 |
- load p50: fs_native below manifest_fs by ~5-30 ms everywhere; manifest_fs carries more store traffic at the same fraction. Diagnosis: loadlat.sh.

## 2026-12-04 load latency diagnosis (loadlat.sh; 8 MiB, 30 s cells, 2 blocks)
Load p50 / p99 ms, total GiB/s:
| FS | store % | fs_native | merged mfs | fixed Rust mfs | nixl_store_dynamic |
|---|---|---|---|---|---|
| pNFS | 0 | 49 / 76, 19.8 | 50 / 73-76, 19.6-19.9 | 49-51 / 72-84, 19.0-20.1 | 52 / 89-93, 18.2-18.6 |
| pNFS | 20 | 37 / 65, 13.9 | 46 / 89, 16.5 | 46-49 / 94-107, 14.9-16.2 | 71-73 / 256-280, 9.3 |
| pNFS | 50 | 35 / 54, 8.0 | 43-45 / 107-113, 10.4-10.8 | 42-47 / 122-132, 10.0-10.3 | 140-146 / 337-359, 5.7 |
| CephFS | 0 | 80-83 / 120-132, 11.8-12.3 | 82 / 125-132, 11.9-12.0 | 82-86 / 123-136, 11.4-12.1 | 84-94 / 125-138, 10.8-12.0 |
| CephFS | 20 | 49-52 / 87-96, 5.8-7.1 | 71-72 / 193-199, 7.8-8.3 | 70-71 / 156-172, 7.8-8.2 | 67 / 936-1326, 2.9-3.1 |
| CephFS | 50 | 46-47 / 86-96, 3.4-3.8 | 56-59 / 261-279, 4.4-4.7 | 56-57 / 216-245, 4.7-4.8 | 629-639 / 1910-1959, 1.6 |
- pNFS fs_native first block only (second missing from output). Load-only: parity on both FS, checks on/off equal
  (no-check load-only 50 ms pNFS, 80-82 ms CephFS). No-check mixed cells invalid: the patched checksum is also used by
  stores, so every store failed (store GiB/s 0).
- Mixed: fs_native's loads are faster partly because its stores are slower (less traffic). On CephFS the mfs load
  p99 is ~2-3x fs_native's with only ~1.2x the store traffic: likely loads queue behind segment writes on the OSDs
  (64 io_threads). Rust engine same: not GIL, not checks. Follow-up: io_threads / load_priority A/B (running), open-loop test.
- io_threads A/B on CephFS (merged, 8 MiB, 30 s, 2 blocks; MFS_IO env in perf.py): 16 = same as 64 (load p50/p99
  72-74/187-193 at 20 %, 59-62/252-327 at 50 %); 8 = load-only throughput -14 % (10.3 GiB/s), load p50 up (82-94),
  p99 slightly down (161-191). Hypothesis "64 writes flood OSD queues" rejected: io_threads is not the lever.
  Remaining explanation: at the same store fraction mfs also carries ~20-35 % more load traffic (loads 6.2-6.7 vs
  4.5-5.7 GiB/s at 20 %) near CephFS saturation, where queueing makes p99 nonlinear. Needs an open-loop
  (fixed offered rate) comparison to settle; harness has none yet. Blog: stated in words, no numbers.

## 2026-12-04 open-loop load latency (openloop.sh; ratio.py --rate-gibps, l2_agent ratio_open)
8 MiB, 16/batch, 8 buffers/instance, fixed arrival rate (latency from arrival), 30 s, 2 blocks, merged Python.
Load p50/p99 ms (mfs vs fs_native), store p50 mfs vs fs_native:
- CephFS 2 GiB/s 20 %: 46/69 vs 47-49/71-78; store 100-108 vs 186-191.
- CephFS 2 GiB/s 50 %: 46-47/72-88 vs 46-47/70-74; store 124 vs 202-206.
- CephFS 4 GiB/s 20 %: 48/107-113 vs 47-48/72-75 (only unfavorable cell: mfs load p99 ~1.5x); store 118-121 vs 242-246.
- CephFS 4 GiB/s 50 %: 53-54/348-478 vs 55-304/5957-8461 (fs_native late 246-522); store 253-278 vs 1364-2351.
- pNFS 4 GiB/s 20/50 %: 28-30/41-49 vs 29-30/44-46; store 62-66 vs 113-115.
- pNFS 8 GiB/s 20 %: 25-27/39-40 vs 30-31/46-48; store 55-59 vs 133-134.
- pNFS 8 GiB/s 50 %: 26-27/58-63 vs 36-387/1188-1532 (fs_native late 567-1185); store 81-85 vs 601-1303.
- nixl_store_dynamic saturates in every CephFS cell and at pNFS 8 GiB/s.
Conclusion: closed-loop mixed load-latency gap was the offered-load difference. Blog updated (6: same offered load; 8: one CephFS tail case in words).
- GlusterFS (added 2026-12-04, same setup): 2 GiB/s 20 %: 72-77/109-120 vs 83-87/144-148; store 145 vs 423-436.
  2 GiB/s 50 %: 78-79/113-127 vs 103-107/177-179; store 144-145 vs 506-537.
  4 GiB/s 20 %: 83-93/219-316 vs 98-105/768-1235 (fs_native late 82-107); store 164-201 vs 1327-1370.
  4 GiB/s 50 %: 90-114/359-810 vs 6706-7617/16841-18880 (fs_native late 808-840; mfs late 80 in block 0, 0 in block 1);
  store 167-179 vs 9848-10971. nixl_store_dynamic saturated in every GlusterFS cell.
  Blog 6 "in every case" holds on all three FS; store median wording -> "about half or less".

## 2026-12-04 store-fraction sweep at 4 and 32 MiB (latsweep.sh, FRAC_TAG=FR2, 15 s, 2 blocks, merged Python)
Total GiB/s (store + load), mfs / fs_native / nixl_store_dynamic, per block:
- pNFS 4 MiB: 20 % 15.6/9.1-9.6/4.7-5.0; 40 % 12.2-12.3/5.9-6.2/3.5-3.6; 60 % 9.5-9.6/4.4-4.6/2.7-2.8; 80 % 7.7/3.4-3.5/2.2-2.4.
- pNFS 32 MiB: 20 % 13.7-13.9/14.6-14.8/14.0-14.3 (fs_native +6 %, nixl +3 %); 40 % 10.9-11.0/10.9/10.7-10.8;
  60 % 8.4/8.0/8.2; 80 % 6.5-6.7/6.0-6.2/6.3-6.4.
- CephFS 4 MiB: 20 % 7.5/6.4-6.5/7.2-7.5 (tie with nixl); 40 % 5.0-5.2/4.4-4.5/5.2-5.3 (nixl +2 %);
  60 % 3.9-4.2/3.2-3.3/4.0; 80 % 3.0-3.1/2.5-2.6/3.0-3.2.
- CephFS 32 MiB: 20 % 6.5/6.4-6.6/3.3-3.5; 40 % 4.8/4.7/2.1-2.2; 60 % 3.6-3.8/3.4/1.5-1.6; 80 % 2.8-3.0/2.6-2.7/1.1-1.3.
- GlusterFS 4 MiB: 20 % 6.3-7.1/3.5-3.6/1.3-1.5; 40 % 5.4-5.7/2.2-2.3/1.0-1.1; 60 % 4.4-4.7/1.6/0.7; 80 % 4.0-4.2/1.1-1.2/0.6.
- GlusterFS 32 MiB: 20 % 5.5-6.2/5.0-5.3/2.1-2.2; 40 % 4.9-5.2/4.1-4.2/1.8-1.9; 60 % 4.3-4.6/3.3-3.4/1.6; 80 % 3.8-4.0/2.9/1.3-1.4.
mfs highest by mean in 22 of 24 here (46 of 48 with the 8/16 MiB sweep); exceptions pNFS 32 MiB 20 % (fs_native) and
CephFS 4 MiB 40 % (nixl_store_dynamic, within run spread). Blog 6 now "46 of 48"; 8 "32 MiB: at or near parity on pNFS and CephFS".
