# kvlog: a KV-aware, log-structured multi-NVMe L2 adapter

Status: implemented in Rust (`rust/kvlog_native`) behind a thin Python L2
shell, and under evaluation (2026-12-03). The Korean draft `design.ko.md` is
the long-form design; this note is the English summary that ships with the
plugin; `native-port.md` lists the engine's contract and tests.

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

**Pieces.** With fewer ranks than devices, one chunk object sits on one
device, so a short prefix uses only a few devices and uneven chunk counts
pile load on some of them. The engine therefore splits a large object into
`p = clamp(min(width // ranks, S // U), 1, width // ranks)` pieces, where `S`
is the payload size, `ranks` the key's world size, `width` the stripe width
and `U` = 8 MiB (the default `stripe_unit_target_bytes`; there is no knob).
Pieces are contiguous parts of the payload; all but the last are a 4 KiB
multiple (so each starts aligned in the caller's buffer), and the last takes
the rest. With `p == 1` the object is stored exactly as before. On 8
devices, an 80 MiB tp1 object becomes 8 pieces of 10 MiB, a 32 MiB tp1
object 4 of 8 MiB, a 16 MiB tp2 object 2 of 8 MiB, and tp8 objects stay
whole. The shell still sees one key and one buffer: a load reads every piece
into its offset of the buffer, and usage, status and listing count logical
objects and bytes.

Placement treats piece `i` of rank `r` as virtual rank `r * p + i` of
`ranks * p`, so a chunk's ranks and pieces cover the window as ranks alone
do when `ranks >= width`. PSP keeps the chain base and extent logic: piece
`i` goes to slot `stripe_slot(r * p, ranks * p, pos, u_max, width) + i`,
with `u_max` taken from the piece size; the hint-less fallback uses slot
`(r * p + i) % width`, and hash placement puts piece `i` on slot `i` from the
hash's base device. A store batch orders pieces by device (stably, so in
chunk order), which keeps each device's run, and later its reads, coalesced.

### 2.3 Gang- and prefix-closed reclaim (D3)

A chunk is usable only when all of its ranks and object groups are present.
Eviction therefore drops a whole gang. A gang is dropped only when every
member is unlocked; otherwise the whole gang is skipped and reclaim retries.

Gang drops are recorded by best-effort tombstones. When reclaim, a torn
object or a device failure drops a gang, each dropped member gets a
tombstone on its own device (members on a failed device need none), so
recovery does not bring the chunk back half present. The seq is taken under
the index lock at the drop, so a re-store of a member that follows the drop
outranks it. A gang wholly in the reclaimed segment needs none; one with a
member elsewhere gets a tombstone for the victim's members too, so a failed
release or a crash before it cannot bring them back without their siblings.
A gang-drop tombstone carries the gang hash in the header's gang field (a
delete's carries 0; v4 readers ignore the field), and reclaim keeps it when
it carries the tombstone. Recovery applies the gang rule: when a gang-drop
tombstone of gang `g` wins for one member, every indexed member of `g` with
an older seq is dropped and tombstoned too, so a sibling whose own
tombstone never landed (a crash between devices, no space, a failed device
that came back) does not come back alone. A device without space for them
is skipped; the rule then covers the gang if any one of its tombstones
landed. A reclaim victim whose dropped gang reaches outside it and none of
whose tombstones landed is not released: it keeps those tombstones as
owed, writes them first on its next pass, and is released only once they
land (else its release would leave the outside members to come back
alone). A whole-object copy that failed to land but is on the media (a
write error after its reservation, retried elsewhere) is tombstoned with
its gang if a drop takes the gang, as a split object is.

A store task reports success only for objects still indexed as it wrote
them when its last object lands: an object a reclaim, device failure or
delete dropped while the task waited for its others (one rank of a gang
whose other rank was still queued) fails the task, is left out of its
"stored" event and is not counted in its bytes. A key already indexed is
a duplicate and is not written again. A key planned by a store still in
flight is not written again either, so two tasks never write two versions
of one key concurrently, but it fails the second task (the first write may
still fail; the caller may retry).

A delete is per key: deleting one rank of a gang leaves its other ranks
indexed, at runtime and after a restart (delete tombstones carry no gang).

A split object is one gang member: its pieces share its identity, lock,
entry and seq. Reclaiming a segment that holds any piece, a device failure
under any piece, a torn piece and a delete all drop the whole object and its
gang; its gang tombstone (one per object, with the object's identity)
covers every piece. A split object always gets one, even alone in its
gang: on the first healthy device holding one of its pieces, or else on the
first healthy device, since recovery honours a tombstone on any device. It
always counts as reaching outside the reclaimed segment.

An object's pieces never share a device. Each piece is bound to a device at
the store; a retry after a full or failed device skips the devices its
siblings are bound for, and when none is left the object is shed (and
counted once in `shed`) and the store fails.

### 2.4 Crash recovery without a journal (D6)

Each segment starts with a header carrying the segment epoch. Every object
header carries its identity hash, its gang, its payload xxh3-64, and a
record sequence. Recovery scans segment headers in parallel, validates
checksums and epochs, and reconstructs the index. A torn header is skipped
by one alignment unit and scanning continues, so one bad record does not
discard the rest of a sealed segment. On a dirty device a header of an older
epoch is skipped the same way, since it may sit in a reservation whose write
never landed (in flight at the crash) with newer records after it. This
resync reads on to the end of the segment (1 MiB reads, checking 4 KiB
candidates), since writes in flight at a crash can leave a hole as long as
their reservations. A dirty open can therefore read every byte of each
segment in use, which takes longer than a clean open (the clean marker
stops each scan at the first stale record). A failed
write keeps the device dirty until its segment is released, and a delete
aborted after reserving space fills the reservation with padding tombstones
(no identity, seq 0), so a clean scan never meets a hole. The recovered
object's payload is verified on its first load. Durability assumes devices
with power-loss protection or a write-through cache: kvlog issues no cache
flush or FUA writes.

A recovered whole object is indexed from its header alone, so a lookup can
hit an object whose payload a crash left unwritten (its reservation was
taken and its header landed, its payload did not). Its first load checks
the payload xxh3, fails that load (the caller gets a miss, never the
bytes), and drops and tombstones the object with its gang, as a torn
object (tests `first_load_after_recovery_drops_torn_object`,
`torn_gang_drop_is_durable`). After a crash, a lookup hit followed by a
failed load of the same key is this path.

A piece record is an ordinary object record whose identity is the object's
and whose header key is the storage key plus a 13-byte suffix: a NUL byte,
the piece index `i` and count `p` as little-endian u16, and the write's
generation as a little-endian u64. The generation is random per engine
open: when a device that held the newest records is absent at a restart,
the clock can reissue a seq, and the generation keeps two writes of one key
at one seq apart. There is no reserved header field, so this keeps the v4
header layout and leaves `p == 1` records byte-identical. A record is read
as a piece only on a version-5 device, and only when its key ends in a
well-formed suffix (`i < p`, `p > 1`) and the key without the suffix hashes
to the record's identity (a whole object's identity hashes its whole key),
so no storage key is ever taken for a piece. Recovery groups the records of
an identity's newest seq by generation and indexes the object from the
first generation, in scan order, with all `p` pieces (the first copy of
each) on `p` distinct devices; each piece has its own payload xxh3, checked
on its first load. Every read, whole or piece, also checks that the header
carries the expected segment epoch, seq and piece `i` of `p`, and fails the
load otherwise. A partial object (a piece
never written, lost to a crash, or on a device that did not open) is not
served: its gang is dropped as a gang drop does, and tombstoned with it, so
the members cannot come back without it once its leftover pieces are
reclaimed. Pieces of one write that share a device make the object partial
too. A store indexes an object only
after its last piece landed; until then each landed piece keeps its segment
pending, so reclaim cannot take it first.

**Pieces flag.** Format v4 readers reject any superblock version but 4
(after the checksum), so "v4 plus pieces" is version 5, with the v4 layout
unchanged. A new field after the v4 body would move the checksum, and a v4
reader would then take the superblock as missing and, with
`format_if_empty`, reformat the device instead of refusing it. Each device
gets version 5 (both copies, then fsync) just before the first piece is
written, not at format time: a pool that never splits an object stays v4
and readable by a v4-only reader, and v4 pools stay byte-identical. A device that cannot take the flag is failed, so no piece
lands on an unflagged device. Once set, the flag is never cleared. An open
that finds the two copies disagreeing on the flag (a crash between the two
writes) rewrites both as version 5 and syncs before any other I/O, so
losing the v5 copy later cannot let a v4 reader open the device.

### 2.5 Durable delete (v4)

Format v4 adds a monotonic `seq` to every record and a tombstone record
(`KVLOGDL1`, no payload, no storage key). A delete allocates a delete seq
and appends a tombstone to the target device before the caller is told the
delete completed. A tombstone names the object's identity, which all pieces
of a split object share, so one tombstone deletes every piece. Recovery keeps the highest-seq record per identity: a
tombstone winner stays deleted, while a re-store with a later seq wins over
the tombstone. Evicted segments are invalidated on disk before they return
to the free list; if invalidation fails, the segment is never reallocated.
A segment is not released while a load reads from it (each segment keeps a
count of the reads on it, taken under the index lock at submit), so a read
never returns a header of one write and a payload of the next.

Reclaim carries tombstones forward, as log-structured GC does. Each segment
keeps in memory the newest tombstone seq per identity it holds (rebuilt by
the recovery scan) and the seq of its oldest object record, counted from the
reservation on, whether or not the index accepts the copy (a duplicate or
failed copy can still be read back by recovery). Before a victim
is released, every tombstone of it that is newer than the oldest object
record in any other segment, on any device, is rewritten with the same
identity and seq into the device's write segment; the others are dropped.
If that write gets no space or fails, the victim stays and reclaim tries the
next one. A victim's tombstones are carried once: a later pass over the
same victim (its release waited, e.g. on a pinned read) does not write
them again. Reclaim used to wait until no older record existed anywhere, and
because a delete writes to every device, two devices' tombstone segments
could wait on each other forever; carrying never waits on another segment.
A crash before the copy is durable leaves the victim intact, and one after
it leaves two equal copies, so recovery is unchanged. One reclaim pass runs
at a time, takes each segment at most once, and leaves a device when a carry
took the space its release gave back. A victim whose needed tombstones fill
as much space as it holds is skipped: carrying them would free nothing, on
every pass, until the older record that pins them goes.

A delete batch larger than one tombstone run is written in chunks. Only the
keys of chunks that some device recorded are announced deleted; the others
are rolled back, unless a newer delete of the key happened meanwhile. A
rolled-back entry goes back into the index only while every segment it
spans keeps its epoch, is not free and is not being reclaimed, and its
device is healthy, and only with its gang: every member the gang had at the
delete must be indexed or going back too (reclaim may have dropped a
sibling meanwhile). Otherwise it is announced deleted and its bytes are
subtracted, as the delete would have done. An entry a newer store replaced
meanwhile only has its bytes subtracted. An I/O error while reserving
tombstone space counts toward the device's error streak. The runtime
record of a delete (what an older in-flight store or a rollback consults)
is forgotten once no store older than it is in flight and no delete is
still writing. Delete calls run one at a time, through their tombstone
write or rollback, so two failed deletes of one gang's members restore the
gang whole.

**What delete guarantees.** A completed delete makes the key unreadable at
runtime and, after a clean shutdown on media that keeps completed writes,
after a restart. It does not guarantee that a deleted key never returns
after a restart. It can come back:

- after a crash between a tombstone write and its carry or the release of
  the segment it was carried from, if the copy did not land (§2.4);
- when a gang-drop tombstone and a later re-store of a member race: the
  gang rule drops only members with an older seq than the winning gang
  tombstone, and carry keeps only the newest tombstone per identity in a
  segment, so an older gang tombstone of the identity is not carried;
- after a segment release: the release zeroes only the header, so the
  epoch of the records behind it is not kept on the media, and a later
  open whose clock starts below it can read stale records as current;
- from a device absent at open that rejoins later (§7);
- on a device with a volatile write cache and no power-loss protection,
  since kvlog issues no flush or FUA (§2.4);
- in part, for a gang reclaim evicted: a victim whose gang tombstones could
  not be written yet keeps them owed and stays (§2.3), but the segment
  holding a sibling member owes none and can be released meanwhile; a
  crash before the owed tombstones land then brings back the members in
  the owing victim without that sibling.

A returned key carries the bytes stored under it: KV payloads are
addressed by chunk hash, so the cost is accounting and listener drift, not
wrong data. Delete is not a secure-erase or tenant-data-removal mechanism:
records stay on the media until their segment is reused, and isolation
between tenants is the `cache_salt` in the key, not deletion.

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

**Model.** By Little's law a device delivers `BW = bytes in flight /
latency`, and its latency grows once its internal parallelism is full, so
what keeps a drive at its ceiling is bytes in flight, whatever the request
size. fio on one PM1743-class drive (io_uring, O_DIRECT, random reads):
16 MiB in flight gives 3.3 to 3.8 GB/s (128 KiB x 128, 1 MiB x 16), 32 MiB
gives 6.52 GB/s (512 KiB x 64), 64 MiB gives 6.45 to 6.54 GB/s (1 MiB x 64,
4 MiB x 16), the ceiling. So each kind's budget,
`max_inflight_bytes_per_device`, is 64 MiB: twice the 32 MiB knee, as
bytes being completed or resubmitted are not on the wire. Writes use the
same budget: the same bandwidth-delay product bounds them, and sequential
log writes need no more than random reads do.

The budget only holds if the bytes it counts are on the device:

- A run is charged when it starts, but its parts are released as each
  completes. A run is issued in parts of at most `max_io`, the largest
  request the block queue takes unsplit (`min(max_sectors_kb,
  max_segments x 4 KiB)` from sysfs; 128 KiB on the PM1743). Charged and
  released at run granularity, a device drained to near zero before a
  run's last part came back and its budget was released. With 1 MiB
  objects (16 MiB runs, four in flight) the drive then holds about half
  the budget on average, which the fio numbers put near 5 GB/s, as
  measured (40.7 GB/s on 8 drives at Q16); runs of 32 to 80 MiB (two of
  64 MiB in flight under the two-ops rule, 128 MiB charged) keep 64 MiB
  on the drive and reached the ceiling (49 to 51 GB/s).
- The ring depth must not bind before the budget: both budgets in the
  smallest request a run makes (`object_span(1, align)`, 16 KiB), capped
  by the requests the queue below holds (`nr_requests`, 1023 on the
  PM1743), since more would only wait for a tag inside the kernel. A
  fixed count of 4 runs held 4 x 1 MiB of small random objects in flight.
- Parts within `max_io` are issued inline by `io_uring_enter`. A larger
  request needs a split, which the block layer refuses for a `REQ_NOWAIT`
  bio, so io_uring retries it on an io-wq worker; perf on 1 MiB loads put
  69 % of CPU in those workers (page pinning, `bio_split_io_at`). The
  pinning stays (now in the ring thread); the failed inline attempt, the
  hand-off and the split go.

Loads already merge objects of one task that are contiguous on a device
into one run: a tp8 request of 16 chunks of 1 MiB stores each rank's row
as one 16 MiB run and loads it back as one run per device. One request
alone (Q1) therefore offers each device 16 MiB, below the knee; Q1
latency is that run's service time (16 MiB at 6.5 GB/s, 2.6 ms) plus the
per-request software path, not a scheduling limit.

The payload hasher pool hashes every stored byte before its write, so it
must keep up with the drives: `devices x ceil(W / R)` threads (at most
the CPUs), with W = 6.5 GB/s per drive and R = 4.85 GB/s, one thread's
xxh3 rate on cold memory while 16 run (77.6 GB/s; 8.8 GB/s alone, 6.2 at
8). That is 2 per device, 9.7 GB/s of hashing per drive.

### 2.8 L2 interface

- `get_usage()` reports real aggregate bytes and the sum of segment
  capacity.
- `supports_global_eviction` is `False`; kvlog reclaims segments itself and
  the controller must not run a second global LRU.
- `list_l2_keys(model_name, page_size, cursor)` pages the index.
- `report_status()` exposes per-device health, free space, bytes, and the
  tombstone, reclaim, and failure counters.

## 3. Implementation

The engine is the Rust crate `rust/kvlog_native` (PyO3, abi3): format,
device logs with io_uring, index, placement, reclaim, tombstones and
recovery (`native-port.md`). `lmcache_l2_plugins/kvlog/native_adapter.py`
is the thin Python shell: it keeps the L2 API, key encoding, eventfds,
result bitmaps and listener dispatch, and holds no engine state. There is
no Python engine and no fallback: a missing `kvlog_native` fails at
import.

The design was first built as a Python engine with the same format and
rules. That engine is not shipped; it was kept locally as a validation
oracle (golden pools, differential runs and crash seeds against the Rust
engine), see `native-port.md` section 2.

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

The tables below were measured with the Python engine of the same design
and format (15 drives). The Rust engine's 8-drive E1/E2 runs are in the
PR description; its 15-drive matrix is pending.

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
- The 1 MiB store numbers above are the Python engine's, limited by
  per-object Python work; the Rust engine's 15-drive numbers are pending.
- Steady-state device WAF is not measured yet; the current WAF 1.000 is a
  fresh-fill result.
- Parent links, orphan-suffix cleanup, proven reinsertion, TLC/QLC
  graduation, endurance budgets, discard, and reconfigure/drain are not
  implemented.
- Errors and recovery are tested on file-backed devices and one real-drive
  crash run; a broader hardware fault matrix remains.
- Tombstone compaction is seq-based (§2.5): a tombstone is carried forward
  while an older object record exists on any device (failed devices' media
  included), so a failed device that is never replaced keeps newer
  tombstones circulating. A device with no free segment and only victims
  whose carries need space cannot reclaim until a victim needs no carry.
  On a nearly full device with very few segments, a victim's owed gang
  tombstones and another victim's needed carry can each wait for space
  the other would free, and a carry that failed part-way is retried from
  its start; reclaim then stalls until space frees. No reclaim-reserved
  space exists yet.
- A device absent at open contributes no carry floor: its older records do
  not keep tombstones alive, so if it returns later, records it holds may
  come back. It also contributes no clock: seqs issued while it is away can
  repeat ones it holds. For split objects the piece generation keeps the
  writes apart, but a whole object's stale record on the returning device
  can tie with, or outrank, a newer store or delete.
- Recovery restores what landed, per object. The controller stores the
  ranks of a chunk as separate tasks, and nothing on the media records how
  many members a gang has (MLA `tp_replicas` gangs legitimately lack
  ranks), so a crash while a chunk's ranks are in flight can leave some of
  them indexed and others absent: a partial gang, and a prefix hole when a
  later chunk's ranks all landed. Only chunks whose every rank was
  acknowledged are guaranteed complete; recovery never serves wrong or torn
  bytes for the others.
- The gang rule needs one tombstone of the gang to survive. A gang member
  lost with an absent device, with no tombstone anywhere, still leaves its
  siblings indexed (MLA `tp_replicas` gangs legitimately lack ranks, so
  recovery cannot require every rank). Such partial gangs are not loaded
  through LMCache: its load planner merges the L1 and L2 lookups and folds
  every rank row of a request (`plan_load`), so a chunk any rank misses is
  never planned. They cost capacity and hit rate, not correctness; with one
  of N devices absent, most TP gangs and split objects are partial
  (`kvlog_bench/results/e5x`). The engine does not hide them at lookup:
  that would also turn chunks that L1 and L2 complete together into misses.
- `close()` called from an L2 listener (on the adapter's event thread, or
  inside a poll that dispatches events) only requests the close and returns
  before the engine stops. Its caller must not free in-flight buffers or
  reopen the same pool until `wait_closed()` returns, and must call
  `wait_closed()` outside the listener.
- An internal failure (a Rust panic in the engine, or a crash of the
  adapter's event thread) closes the adapter. Nothing services its event
  fds any more, tasks still in flight may never complete, and later submits fail. If the
  engine itself failed to stop, the adapter deliberately leaks its event fds
  (so a late completion cannot hit a reused fd number), and
  `wait_closed()` returning does not prove the I/O threads stopped. Restart
  the process after such a failure. These paths need a panic or a failing
  log handler, and are not hardened further.
