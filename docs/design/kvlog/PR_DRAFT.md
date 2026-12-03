# PR draft (not posted)

Title: kvlog: a KV-aware, log-structured L2 adapter for multiple local NVMe SSDs

## What this adds

One L2 adapter over every local NVMe device, instead of one filesystem or one
adapter per device. The adapter uses KV-cache semantics rather than generic
striping:

- append-only segment logs per device; eviction discards whole segments and
  copies no live data;
- prefix-striped placement from the lookup's chunk and tensor-parallel rank
  order;
- gang- and prefix-closed reclaim, so a chunk never survives with only some
  of its ranks;
- crash recovery without a journal, with payload verification on the first
  load;
- durable delete: format v4 adds a per-record sequence and tombstone records,
  so an explicit delete survives a restart and a later re-store still wins;
- per-device open, scan, and runtime failure isolation: one missing or dying
  drive degrades the pool instead of taking it down;
- separate read/write in-flight budgets with write aging, so neither side
  starves the other;
- real `get_usage`, `list_l2_keys`, and `supports_global_eviction=False`
  (the adapter reclaims segments itself).

## Why one adapter for several devices (reply to #3210)

The maintainer direction in #3210 was one adapter per device plus a routing
policy. That direction covers simple striping, but not these decisions,
which need a view across devices:

- a chunk's gang spans ranks and object groups; dropping one member without
  the others leaves a half-present chunk that lookup counts as a hit;
- prefix-closed reclaim and TP-aware placement need the chain position and
  rank, which a per-device adapter does not see;
- device failure isolation, reinsertion/graduation, and cross-device read
  scheduling need per-device state in one place.

Measured on the 15-drive node: per-device `fs_native` plus modulo routing
reached 17.7 to 29.4 GB/s at load Q1 and 44 to 52 GB/s at Q16, both below
the single-adapter kvlog and RAID0. The routing layer loses request-level
parallelism in this harness.

## Results

Same harness, hugepage buffers, O_DIRECT and tuning for every system. All
cells, including losses, are in the English design README; the short form:

| System | Store 70B/8B | Store 4 MiB | Load Q1 | Load Q4/Q16 | E2 Q1 TP1/TP8 |
|---|---|---|---|---|---|
| RAID0 + fs_native | 45 to 50 | 37.7 to 39.3 | 48.7 to 51.3 | 50 to 55 | 4.1 / 1.3 ms |
| per-device + routing | 43.4 to 48.8 | 46.9 to 48.2 | 17.3 to 29.4 | 38 to 52 | 9.6 / 3.2 ms |
| kvlog v4 | 41.6 to 48.7 | 27.0 to 38.7 | 17.2 to 43.5 | 49 to 54 | 9.5 / 2.2 ms |

E6 open-loop: RAID0 is 78/193 ms (70B cp0.5), 138/315 ms (70B cp0.9) and
85/300 ms (8B cp0.9); kvlog v4 is 81/207, 145/356 and 148/458 ms. The two
per-device routing variants are 100/221 and 126/273 ms at 70B cp0.5, and
both collapse at 8B cp0.9 (10 to 12 seconds, rr drops thousands of
arrivals). RAID0 wins the tail and store p99; kvlog concedes those cells
and rests its case on KV semantics, crash safety, durable delete and
failure isolation, measured by S1 to S4.

## Testing

- `tests/kvlog`: 90 CPU tests (105 with the repo tests), including durable delete across restart, a
  re-store winning over a tombstone, corrupt-tombstone validation, scan
  resynchronization, reclaim with a locked gang sibling, device open/scan
  failure isolation, run caps, stalled workers, and byte accounting.
- `.github/e2e/kvlog`: a real LMCache server round trip on sparse files.
  Blocked in this environment: the local LMCache v0.5.9rc3 CLI has no
  `--http-port`/`--l2-adapter` arguments and is missing the generated gRPC
  bindings; the harness needs a newer LMCache checkout.
- Real-drive scenarios on 15 NVMe SSDs (v4):
  S1 startup device failure (serves on the rest), S2 runtime failure
  (0 partial gangs, 0 bad payloads, stores rerouted), S3 clean restart
  (2.0 s, 4096 complete gangs) and crash recovery (2.4 s, 0 partial,
  0 bad), S4 capacity pressure (2176 complete, 0 partial, 0 bad).
- `ruff`, `isort`, package tests, and the docs build.

## Limitations

- Short requests are not split over every drive; RAID0 wins that cell.
- The 1 MiB store is limited by per-object Python work.
- Steady-state device WAF is not measured; the reported WAF 1.000 is a
  fresh-fill result.
- Parent links, orphan-suffix cleanup, proven reinsertion, TLC/QLC
  graduation, endurance budgets, discard, and reconfigure/drain are not
  implemented and are documented as future work.
- Tombstone compaction is seq-based: a tombstone segment is reclaimed only
  when no older record exists on any device, so a deleted key cannot
  reappear after restart.
