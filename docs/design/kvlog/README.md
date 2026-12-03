# kvlog: a KV-aware, log-structured multi-NVMe L2 adapter

Status: implemented and under evaluation (2026-12-02). The Korean draft
`design.ko.md` is the long-form design; this note is the English summary
that ships with the plugin.

## 1. Problem

A node can have many local NVMe SSDs, but LMCache's L2 adapters address one
filesystem or device at a time. Deployments therefore either put a RAID0
array under one `fs_native` adapter or run one adapter per device with a
routing policy (LMCache #3210). Both lose properties that a KV cache needs:

- A single device failure in RAID0 loses the whole cache.
- Per-device LRU evicts individual objects, so a tensor-parallel chunk can
  survive with only some of its ranks (a half-present gang that lookup
  reports as a hit but no request can use).
- Neither placement knows the chain position or the tensor-parallel rank.
- File overwrite and filesystem metadata add device write amplification.

kvlog keeps one adapter over all local SSDs and uses KV-cache semantics
instead of generic striping.

## 2. Design

### 2.1 GC-free segment logs (D1)

Each device is an append-only log of large segments (1 GiB by default).
Objects are appended with their headers; eviction discards a whole segment,
oldest epoch first, and copies no live data. The device sees a circular,
sequential write stream.

### 2.2 Prefix-striped placement (D2)

A lookup sends one row of chunk keys per tensor-parallel rank, in chain
order. From a hit, kvlog learns the chain's base device and places the
following store so that rank `r`'s extent `e` goes to window slot
`(r + ranks * e) % width`. Extents grow 1, 2, 4, ... chunks, so short
prefixes fan out over the window and long ones are read in large extents.
The placement balances any prefix across the devices.

Suffix lookups (the engine already holds a prefix) and windows narrower
than one TP group cannot infer chain positions; those stores fall back to
hash placement instead of recording a wrong hint.

### 2.3 Gang- and prefix-closed reclaim (D3)

A chunk is usable only when all of its ranks and object groups are present.
Eviction therefore drops a whole gang. A gang is dropped only when every
member is unlocked; otherwise the whole gang is skipped and reclaim retries.

### 2.4 Crash recovery without a journal (D6)

Each segment starts with a header carrying the segment epoch. Every object
header carries its identity hash, its gang, its payload xxh3-64, and a
record sequence. Recovery scans segment headers in parallel, validates
checksums and epochs, and reconstructs the index. A torn header is skipped
by one alignment unit and scanning continues, so one bad record does not
discard the rest of a sealed segment. The recovered object's payload is
verified on its first load.

### 2.5 Durable delete (v4)

Format v4 adds a monotonic `seq` to every record and a tombstone record
(`KVLOGDL1`, no payload, no storage key). A delete allocates a delete seq
and appends a tombstone to the target device before the caller is told the
delete completed. Recovery keeps the highest-seq record per identity: a
tombstone winner stays deleted, while a re-store with a later seq wins over
the tombstone. A segment that holds tombstones is reclaimed only when it is
the oldest sealed segment on its device, so a reclaimed tombstone cannot
resurrect an older object. Evicted segments are invalidated on disk before
they return to the free list; if invalidation fails, the segment is never
reallocated.

### 2.6 Device failure isolation (D6)

A device that fails to open or to scan is replaced by a failed stub; the
rest of the pool keeps serving. A device that reaches the consecutive-error
threshold is marked failed, its entries (and their gangs) are dropped, and
placement and retry skip it. A write that lands after its device failed is
retried on another device.

### 2.7 Read/write scheduling

Reads and writes have separate in-flight byte budgets, and reads have
priority. A write that has waited `write_age_ms` (default 50) is dispatched
ahead of reads, but at most once in a row, so neither side can starve the
other under a sustained load.

### 2.8 L2 interface

- `get_usage()` reports real aggregate bytes and the sum of segment
  capacity.
- `supports_global_eviction` is `False`; kvlog reclaims segments itself and
  the controller must not run a second global LRU.
- `list_l2_keys(model_name, page_size, cursor)` pages the index.
- `report_status()` exposes per-device health, free space, bytes, and the
  tombstone, reclaim, and failure counters.

## 3. Rust transition

The maintainer direction is a thin Python shell over a native connector.
`rust/kvlog_native` is the stage-1 PyO3 crate: it owns the segment files
(`super`, `log`, `segment.<idx>`), records, scan, and tombstones;
`lmcache_l2_plugins/kvlog/connector.py` is the Python boundary. O_DIRECT, the
native index, and eviction follow in later stages. See
`docs/design/kvlog/rust_port.md`.

## 4. Implementation status

| Item | Status |
|---|---|
| D1 GC-free segment logs | implemented |
| D2 PSP and gang/prefix reclaim | implemented (no parent links) |
| D3 epoch-ordered reclaim | gang reclaim implemented; parent link and orphan-suffix cleanup not implemented |
| D4 prefix-order reads, read/write split, write aging | implemented |
| D5 proven graduation, endurance token bucket | not implemented (single tier) |
| D6 journal-free recovery, device isolation | implemented |
| Durable delete (tombstones, seq) | implemented (v4) |
| usage, list_l2_keys, no global eviction | implemented |
| segment summary, 64-shard index, discard, reconfigure/drain | not implemented |

## 5. Evaluation

The same harness, hugepage buffers, O_DIRECT, and tuning are used for every
system. E1 numbers merge two runs; ranges show the spread. Every cell is
reported, including the ones kvlog loses.

E1 (GB/s; load at Q1/Q4/Q16):

| System | Store 70B/8B | Store 4 MiB | Store 1 MiB | Load Q1 | Load Q4 | Load Q16 | E2 Q1 TP1/TP8 |
|---|---|---|---|---|---|---|---|
| RAID0 + fs_native | 45 to 50 | 37.7 to 39.3 | 9.5 to 10.8 | 48.7 to 51.3 | 53.8 to 54.9 | 50.1 to 53.3 | 4.1 / 1.3 ms |
| per-device + routing | 43.4 to 48.8 | 46.9 to 48.2 | 11.8 to 12.0 | 17.3 to 29.4 | 37.9 to 51.0 | 44.8 to 51.8 | 9.6 / 3.2 ms |
| kvlog v4 (PSP) | 41.6 to 48.7 | 27.0 to 38.7 | 8.6 | 17.2 to 43.5 | 52.2 to 54.5 | 49.1 to 53.1 | 9.5 / 2.2 ms |

E6 open-loop (H100 model; TTFT is p50/p99):

| System | 70B cp0.5 | 70B cp0.9 | 8B cp0.9 | store p99 |
|---|---|---|---|---|
| RAID0 + fs_native | 78/193 ms | 138/315 ms | 85/300 ms | 6.8 to 9.8 ms |
| kvlog v4 | 81/207 ms | 145/356 ms | 148/458 ms | 17 to 62 ms |
| per-device modulo | 100/221 ms | 182/524 ms | 10470/11294 ms | 278 ms |
| per-device rr | 126/273 ms | 236/605 ms | 12130/13224 ms | 259 ms |

What this shows:

- RAID0 is the raw ceiling. It wins Q1, short-request latency, store p99
  and the open-loop tail. kvlog concedes those cells.
- Per-device adapters plus routing lose request-level parallelism: Q1 17.3
  to 29.4 GB/s, and both routing variants collapse under the 8B open-loop
  load (TTFT of 6 to 12 seconds, thousands of dropped arrivals for rr).
  This is the measured rebuttal to the #3210 direction on this node.
- kvlog is competitive on large-object store and Q4/Q16. Its weak cells are
  1 MiB and 4 MiB store, where per-object work dominates.
- The value claim therefore rests on the properties RAID0 and object-level
  file caches do not have: gang/prefix closure, durable delete, crash
  recovery, device failure isolation, and TP-aware placement. S1 to S4
  measure those.

Scenarios on the 15 drives (v4):

| Scenario | Result |
|---|---|
| S1 startup device failure | adapter starts on the other devices; 64 chains stored/loaded |
| S2 runtime device failure | busiest device failed; 0 partial gangs, 0 bad payloads, 64 new chains stored |
| S3 clean restart | 2.0 s recovery; 4096 complete gangs, 0 partial, 0 bad |
| S3 crash (SIGKILL) | 2.4 s recovery; 3520 complete, 0 partial, 576 absent, 0 bad |
| S4 capacity pressure | 60 segments reclaimed; 2176 complete, 0 partial, 1920 absent, 0 bad |

Rate-controlled mixed read/write (40 GB/s offered total; achieved mix and
per-side p99):

| Target write % | Achieved write % | Read GB/s | Write GB/s | Read p99 ms | Write p99 ms |
|---|---|---|---|---|---|
| 0 | 0.0 | 31.8 | 0.0 | 267 | - |
| 20 | 19.2 | 25.2 | 6.0 | 296 | 318 |
| 40 | 38.6 | 18.7 | 11.7 | 351 | 144 |
| 60 | 56.8 | 12.3 | 16.2 | 487 | 187 |
| 80 | 73.3 | 6.1 | 16.6 | 616 | 591 |
| 100 | 100 | 0.0 | 18.9 | - | 125 |

The mix tracks the offer; neither side collapses while the other dominates.
## 6. Related work

- LMCache #3210 (one adapter per device plus routing), #4260 (hash
  striping), #4752 (rendezvous hashing), #4832 (gang eviction).
- Mooncake RFC #1772/#1998, Dynamo KVBM, llm-d, SGLang hierarchical cache.
- Log-structured and KV-aware SSD work: KVell, Range, FDP-CacheLib, SARIA,
  Gandalf, Swarm, Mooncake. The design document's section 15 has the full
  list and the delta.

The novelty is the combination: chain-position striping, gang- and
prefix-closed reclaim across independent segment logs with no copying, a
crash-safe delete record, and per-device failure isolation inside one L2
adapter. Each mechanism alone is incremental; the claim is the combination
and its KV-cache semantics.

## 7. Limitations

- Single-request latency is worse than RAID0 because a short request is not
  split across every drive by design.
- 1 MiB object store is limited by per-object Python work.
- Steady-state device WAF is not measured yet; the current WAF 1.000 is a
  fresh-fill result.
- Parent links, orphan-suffix cleanup, proven reinsertion, TLC/QLC
  graduation, endurance budgets, discard, and reconfigure/drain are not
  implemented.
- Errors and recovery are tested on file-backed devices and one real-drive
  crash run; a broader hardware fault matrix remains.
- Tombstone compaction is seq-based: a segment holding tombstones is
  reclaimed only when no record older than its newest delete seq exists on
  any device (failed devices' media included). A tombstone is never erased
  while a lower-seq copy can still exist.
