# kvlog Rust engine

The kvlog engine (device log, recovery, tombstones, placement and reclaim)
in Rust (`rust/kvlog_native`), behind a thin Python L2 shell
(`lmcache_l2_plugins/kvlog/native_adapter.py`). There is one engine: no
engine parameter, no runtime switch and no Python fallback; a missing
engine fails at import.

The design was first implemented as a Python engine with the same on-disk
format (v4, and v5 for split objects) and the same rules. That engine is not
shipped. It was kept locally as the validation oracle: its answers on
generated pools were frozen and the Rust engine was checked against them
(section 2).

## 1. Contract inventory

Everything a caller (LMCache), an operator, another process, or the files on
disk can observe. The Rust engine reproduces each item of the Python
engine's contract or lists it under Differences (section 5).

### 1.1 Config

`pool_name`, `devices` (whole block devices or files), `capacity_bytes`,
`format_if_empty`, `segment_bytes` (default 1 GiB, a 32 MiB multiple),
`align_bytes` (default 16 KiB), `use_odirect`, `placement` (psp|hash),
`stripe_width`, `stripe_unit_target_bytes`, `io_threads_per_device`,
`max_inflight_bytes_per_device`, `write_age_ms`, reclaim watermarks and lock
wait, chain hint TTL/bound, `fail_threshold`, `delete_wait_ms`,
`verify_payload_on_read`.

### 1.2 Constructor

Open every device; validate the superblock (magic, version 4, pool name,
device uuid, geometry); refuse v3 or a foreign pool unless
`format_if_empty`; replace a device that fails to open or scan with a failed
slot; recover every healthy device (segment/record scan); start the
reclaimer; seed usage from the recovered objects.

### 1.3 Interface methods

`submit_store_task`, `submit_lookup_and_lock_task`,
`submit_load_task`, `submit_unlock`, `delete`, `register_listener`,
`get_usage`, `list_l2_keys`, `report_status`, `close`, the three event fds,
and `supports_global_eviction == False`. The engine's placement sees the
lookup rows and keeps the PSP rules and hint fallbacks (suffix lookups,
width < world size).

### 1.4 Notification order

`on_l2_keys_stored` after the bytes are charged at insert; deletion after
the entry is dropped and the tombstone is durable; no stored notification
for a key whose entry vanished; one listener exception never loses a result.
A store task whose object was dropped (reclaim, failure, delete) before the
task's last object landed fails, and that object is left out of its
"stored" event and its byte count.

### 1.5 Status keys

`is_healthy`, `type`, `placement`, `stripe_width`, `objects`,
`chain_hints`, `bytes_used`, `capacity_bytes`, `stats` (stored, dedup, shed,
store_failures, loaded, load_failures, hint_hits/misses, reclaimed_*,
gang_drops, torn_dropped, deleted_tombstoned, tombstone_bytes,
delete_io_errors, psp_fallbacks), and per-device path/failed/free_fraction/
queued/bytes.

### 1.6 Close

Stop the reclaimer and workers, fail pending ops, join, write the
clean-shutdown marker, close. The marker is cleared at open, so a crash
forces recovery resynchronization. A listener may call `close` from the
event thread: it then does not join that thread, which ends on its own.

### 1.7 On-disk format (v4)

- Superblock 64 KiB at offset 0 and 64 KiB (`KVLOGSB1`, version 4, pool
  name 32 B, device uuid 16 B, segment bytes, segment count, align, CRC32).
- Segment header 16 KiB at `DATA_START + seg * segment_bytes`
  (`KVLOGSG1`, uuid, segment index, epoch, CRC32).
- Object record 4 KiB header + payload padded to align: magic, epoch,
  payload length, identity 16 B, gang, payload xxh3-64, key length, seq,
  storage key, CRC32.
- Tombstone 4 KiB (`KVLOGDL1`, no payload/key), same seq field; the gang
  field is 0 for a delete and the gang hash for a gang drop.
- Clean marker 4 KiB at 128 KiB (`KVLOGCLEAN`).
- Pieces (both engines): superblock version 5 means v4 plus split objects;
  it is written to every device (both copies, then fsync) before the first
  piece, an open repairs copies that disagree to version 5, and a v4-only
  reader refuses it. A piece record is an object record with the object's
  identity and seq, and a storage key suffixed with NUL, piece index,
  piece count (u16 LE each) and the write's generation (u64 LE, random per
  open); `p == 1` records are unchanged. A key is parsed as a piece's only
  on a v5 device and only when the key without the suffix hashes to the
  record's identity. Recovery indexes a split object only when every piece
  of one generation of its newest seq is present on distinct devices; a
  partial one is dropped with its gang (README section 2.4). Every read
  checks the header's epoch, seq and piece index and count.
- Recovery keeps the highest-seq record per identity; a tombstone winner
  stays deleted; a later re-store wins. A gang-drop tombstone that wins
  drops the older members of its gang. A torn record is resynchronized by
  1 MiB reads at 4 KiB-aligned candidates, to the end of the segment (a
  dirty open reads more than a clean one).

### 1.8 Start and recovery

Scan devices in parallel; clean marker means stop at the first stale record;
dirty means resync. Rebuild the index, gang table, usage; set the clock above
every seq and epoch; announce recovered keys.

### 1.9 Failure handling

Consecutive I/O errors fail a device; open/scan failure substitutes a failed
slot; a failed device's entries and gangs are dropped; a write landing after
failure is retried elsewhere; a full device is never failed; release
invalidation failures use a dedicated counter; reclaim carries a
tombstone forward while an older record can exist (once per victim), and
skips a victim whose carry frees no space. A victim is not released while a
load reads from it (per-segment read pin) or while gang tombstones it owes
(a cross-segment gang none of whose tombstones landed) are unwritten. A
whole-object copy left on the media by a failed write is tombstoned with its
gang. An I/O error while a delete reserves tombstone space counts toward the
error streak.

### 1.10 Limits and constants

1 GiB segments (32 MiB multiple), 16 KiB alignment, 4 KiB headers,
xxh3-128 identity, xxh3-64 payload, 64 MiB maximum run, 256 objects per run,
16 KiB segment header, resync to the end of the segment.

### 1.11 Gaps

Parent links/orphan suffix cleanup, proven reinsertion, TLC/QLC graduation,
endurance token bucket, segment summary, 64-shard index, discard, and
reconfigure/drain are not implemented.

## 2. Tests and validation

Shipped:

- `rust/kvlog_native`: unit tests of the format, the device log and its
  io_uring queue, and the engine (`src/engine/tests.rs`): placement, piece
  split, reclaim and gang closure, durable delete, tombstone carry-forward,
  recovery and resync, failure isolation, stalled worker, full device,
  short write, panicking callbacks, read pins and owed gang tombstones.
- `tests/kvlog/test_native_adapter.py`: the L2 API through the shell
  (round trip, recovery, reclaim, durable delete and re-store, usage and
  listing, PSP fallbacks, listener failure, notification order, close
  from a listener, event fds).
- `tests/kvlog/test_crash_seeds.py`: SIGKILL a writer process during a
  store, split store, delete, release and the clean marker, and after an
  acknowledged record or tombstone; reopen and check that acknowledged
  stores survive, deletes stay deleted, gangs stay whole, and no torn
  payload is served (plus a torn-payload power-loss image).

Local validation against the Python oracle (not shipped, since it needs
the Python engine):

- golden pools written by the Python engine (clean, rotated/evicted,
  deletes and tombstones, torn header clean/dirty, crash tail, split
  pieces) with frozen per-identity winners and per-segment fingerprints;
  the Rust device scan and the Rust engine's recovery match them;
- differential runs of the same generated workload on both engines:
  store/lookup/load/delete answers, notification order, usage and status
  counters;
- crash seeds that kill the Python writer inside its device I/O and reopen
  each image with both engines; both recover the same live set;
- the Python engine's adapter tests, each kept on the shell, ported to a
  Rust engine test, or retired with the engine test that replaces it.

## 3. Design

### 3.1 Split

Rust owns the engine: device log, index, gang table, PSP/hash placement
with chain hints, piece split, reclaim, tombstones and recovery. Python
keeps the L2 API, key encoding, eventfd dispatch and listener plumbing.

### 3.2 FFI surface

`NativeEngine(pool_name, devices, **config, store_efd, load_efd,
event_efd)`: `submit_store`, `lookup_and_lock`, `submit_load`, `unlock`,
`touch`, `delete`, `pop_store_results`, `pop_load_results`, `pop_events`,
`usage`, `list_keys`, `status`, `close`. Python passes key bytes and
buffers; Rust never holds the GIL during I/O. `NativeV4Device` exposes one
device (scan, read) for offline checks.

### 3.3 Threads and the GIL

Per-device I/O workers in Rust; completion is published to Python through
the existing eventfds. The Python shell must not touch a task's buffers once
its completion is visible.

### 3.4 I/O

Runs go through one io_uring per device (README section 2.7 and
`rust/kvlog_native/README.md`); metadata, tombstones and scans use
synchronous `pread`/`pwrite` on the same fd. O_DIRECT with aligned buffers
when `use_odirect`. Read/write in-flight budgets and write aging are in the
engine.

### 3.5 Panics and seams

Panics are caught at every worker and FFI boundary. Test seams inject a
stalled worker, a full device, a short write, a failing listener, and a
crash point.

### 3.6 Packaging

A maturin cdylib pinned to pyo3 0.24.2, abi3-py311; the plugin wheel stays
pure Python and the engine wheel installs through an extra; a missing engine
fails at import, never silently falls back.

## 4. Dependencies and licenses

pyo3 0.24.2 (Apache-2.0/MIT), libc 0.2.191 (MIT/Apache-2.0), io-uring
0.7.17 (MIT/Apache-2.0; pulls bitflags 2.13.2, MIT/Apache-2.0), crc32fast
1.5.6 (MIT/Apache-2.0), xxhash-rust 0.8.21 (MIT/Apache-2.0); the crate is
Apache-2.0. Versions are pinned exactly; `Cargo.lock` is committed.

## 5. Differences from the Python engine

Same format, placement, seq/tombstone rules, notifications and status
keys. Scheduling differs in timing only: the engine releases a run's budget
part by part and derives its ring depth from the budgets and the block
queue (README section 2.7), where Python held `io_threads_per_device` runs
and released a run's bytes when it ended. A submit or delete after `close`
started is refused (failed result, no eventfd write) and a second `close`
waits for the first. `rust/kvlog_native/README.md` lists the recovery
differences (sticky dirty marker, payload check in `NativeV4Device`).

Review fixes after the oracle was frozen are in the Rust engine only, and
the differential runs do not reach these races: read pins, owed gang
tombstones, carrying a victim's tombstones once, tombstoning a failed-write
copy's gang, in-flight store dedup, failing a store task whose object was
dropped before it ended, gang-whole delete rollback, forgetting finished
deletes, and piece width from the healthy devices.

## 6. Results

Real-device evidence for the Rust engine is reported in the PR description.
The rule is: never worse than the Python engine on the measured matrix and
better where software limits (1 MiB store, per-object work); every loss is
reported.

## 7. Rules

- One engine: no runtime switch and no fallback.
- On-disk format v4 is frozen; a pool that holds split objects is version
  5, which a v4-only reader refuses.
- No new config knob without a matching behaviour; the config fields are
  section 1.1.
