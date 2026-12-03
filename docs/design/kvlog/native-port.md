# kvlog Rust engine

The kvlog engine (device log, recovery, tombstones, placement and reclaim)
rewritten in Rust, behind the unchanged Python L2 shell. This follows the
process of PR #14 in `LMCache/lmcache_l2_plugins`: one rewrite and one
cutover. The Python engine is the product and the oracle until the swap;
the swap wires the adapter to Rust and deletes the Python engine after its
answers are frozen in golden pools. There is no engine parameter and no
fallback. On-disk format v4 is unchanged, so a Python release can reopen a
Rust pool and vice versa (rollback).

Status: the Python engine is complete and measured; the Rust port is at
slice 0 (format and device-log skeleton). The DFS file-per-segment backend
under `rust/kvlog_native` is a separate experimental backend, not the port
product; the port implements the v4 device/file image.

## 1. Contract inventory

Everything a caller (LMCache), an operator, another process, or the files on
disk can observe. The Rust engine must reproduce each item or list it under
Differences.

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
and `supports_global_eviction == False`. The Python adapter's placement
policy sees the lookup rows; the port keeps the same PSP rules and the same
hint fallbacks (suffix lookups, width < world size).

### 1.4 Notification order

`on_l2_keys_stored` after the bytes are charged at insert; deletion after
the entry is dropped and the tombstone is durable; no stored notification
for a key whose entry vanished; one listener exception never loses a result.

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
forces recovery resynchronization.

### 1.7 On-disk format (v4)

- Superblock 64 KiB at offset 0 and 64 KiB (`KVLOGSB1`, version 4, pool
  name 32 B, device uuid 16 B, segment bytes, segment count, align, CRC32).
- Segment header 16 KiB at `DATA_START + seg * segment_bytes`
  (`KVLOGSG1`, uuid, segment index, epoch, CRC32).
- Object record 4 KiB header + payload padded to align: magic, epoch,
  payload length, identity 16 B, gang, payload xxh3-64, key length, seq,
  storage key, CRC32.
- Tombstone 4 KiB (`KVLOGDL1`, no payload/key), same seq field.
- Clean marker 4 KiB at 128 KiB (`KVLOGCLEAN`).
- Recovery keeps the highest-seq record per identity; a tombstone winner
  stays deleted; a later re-store wins. A torn record is resynchronized by
  1 MiB reads at 4 KiB-aligned candidates, bounded by 128 MiB.

### 1.8 Start and recovery

Scan devices in parallel; clean marker means stop at the first stale record;
dirty means resync. Rebuild the index, gang table, usage; set the clock above
every seq and epoch; announce recovered keys.

### 1.9 Failure handling

Consecutive I/O errors fail a device; open/scan failure substitutes a failed
slot; a failed device's entries and gangs are dropped; a write landing after
failure is retried elsewhere; a full device is never failed; release
invalidation failures use a dedicated counter; tombstone segments are
reclaimed only when no older record can exist.

### 1.10 Limits and constants

1 GiB segments (32 MiB multiple), 16 KiB alignment, 4 KiB headers,
xxh3-128 identity, xxh3-64 payload, 64 MiB maximum run, 256 objects per run,
16 KiB segment header, 128 MiB resync bound.

### 1.11 Gaps

Parent links/orphan suffix cleanup, proven reinsertion, TLC/QLC graduation,
endurance token bucket, segment summary, 64-shard index, discard, and
reconfigure/drain are not implemented; the port must not claim them.

## 2. Test map

- Every `tests/kvlog/test_kvlog_adapter.py` case is kept or ported:
  round trip, PSP balance, hash placement, recovery, reclaim/gang closure,
  device open/scan failure, run caps, stalled worker, listener failure,
  durable delete/restore/corrupt tombstone, batch usage, scan resync,
  tombstone reclaim barrier, PSP fallbacks, hot-path accounting.
- Golden pools written by the Python engine and read by Rust (offline):
  fresh, rotated/evicted, with deletes and tombstones, torn header, crash
  tail, clean marker present/absent.
- Fingerprints: per segment `(epoch, deletes, min/max seq)` and per identity
  `(seq, is_delete, payload_len, off, storage_key hash)`.
- Crash seeds: kill during store/delete/release; Rust recovers the same
  live set as Python.
- Differential: the Rust engine's store/lookup/load/delete answers match the
  Python oracle on the same generated workload, including the notification
  order and usage numbers.

## 3. Design

### 3.1 Split

Cutover target: the whole engine (device log, index, placement, reclaim,
tombstones) in Rust; Python keeps the L2 API, placement hints passed as
plans, eventfd dispatch, and listener plumbing. Slices:
1. `format` and `device` (superblock, segment, record, scan, allocate,
   write/read, release, clean marker).
2. `engine` (index, gang table, PSP/hash placement, reclaim, delete).
3. Python shell rewrite to call the engine; golden/differential gates.
4. Cutover: delete the Python engine modules, pin the Rust engine wheel.

### 3.2 FFI surface

`NativePool(paths, pool_name, segment_bytes, capacity_bytes, align,
format_if_empty, use_odirect)`, `scan()`, `allocate(slot, span, deletes)`,
`write_object(...)`, `write_tombstones(...)`, `read_object(...)`,
`release(slot, seg)`, `flush()`, `stats()`. Python passes key bytes, buffer
addresses, and plans; Rust never holds the GIL during a syscall.

### 3.3 Threads and the GIL

Per-device I/O workers in Rust; completion is published to Python through
the existing eventfds. The Python shell must not touch a task's buffers once
its completion is visible.

### 3.4 I/O

`pread`/`pwrite` first, `preadv`/`pwritev` for runs; O_DIRECT with aligned
buffers when the device/file supports it, buffered fallback otherwise;
io_uring optional in a later slice. The Python read/write budgets and write
aging are reproduced in the engine.

### 3.5 Panics and seams

Panics are caught at every worker and FFI boundary. Test seams inject a
stalled worker, a full device, a short write, a failing listener, and a
crash point.

### 3.6 Packaging

A maturin cdylib pinned to pyo3 0.24.2, abi3-py311; the plugin wheel stays
pure Python and the engine wheel installs through an extra; a missing engine
fails at import, never silently falls back.

## 4. Dependencies and licenses

pyo3 0.24.2 (Apache-2.0/MIT), libc 0.2.191 (MIT/Apache-2.0), crc32fast
(MIT/Apache-2.0), xxhash-rust (MIT/Apache-2.0), license Apache-2.0. Versions
are pinned exactly; `Cargo.lock` is committed.

## 5. Differences from the Python engine

None targeted for cutover: same format, same placement, same seq/tombstone
rules, same notifications, same status. The DFS file-per-segment backend is
a separate deployment mode and is not part of the cutover.

## 6. Results

Pending. The port must be never worse than Python on the measured cells and
better where software limits (1 MiB store, per-object GIL work). Evidence
from real devices, in the PR #14 style.

## 7. Rule table and PR series

- One engine: no runtime switch, no fallback; the swap deletes Python.
- On-disk format v4 unchanged; rollback by the last Python release.
- Golden pools and fingerprints are frozen before the swap.
- PRs open as drafts; no push or PR without the user's word.
- Slices: format+device, engine, shell, swap; each slice carries its tests
  and evidence. Line budget and validation follow PR #14's
  `PR_VALIDATION_RULES.md`.
