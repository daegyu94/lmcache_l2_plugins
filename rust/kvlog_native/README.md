# kvlog_native

Rust engine of the kvlog LMCache L2 adapter
(`docs/design/kvlog/native-port.md`). The Python shell
`lmcache_l2_plugins/kvlog/native_adapter.py` drives it through
`NativeEngine`. On-disk format v4 (v5 with split objects) is the one the
earlier Python engine wrote, so pools written by either engine reopen with
the other.

## Modules

- `format.rs`: superblock, segment header, object/tombstone records,
  identity (xxh3-128) and gang (xxh3-64) hashes.
- `device.rs`: one device or file. Superblock load/format, clean marker,
  scan with resync to the end of the segment (1 MiB probes at 4 KiB candidates),
  allocate/release, run I/O through io_uring (O_DIRECT with page-aligned
  scratch when `use_odirect`), and the read-first I/O queue with
  read/write in-flight budgets and write aging.
- `engine.rs`: pool, index, gang table, PSP/hash placement with chain
  hints, reclaim, durable delete with tombstones, recovery, failure
  isolation, status counters. Tests in `engine/tests.rs`.
- `pyengine.rs`: the `NativeEngine` PyO3 class for the Python shell.
- `lib.rs`: `NativeV4Device` (one device, for offline scans and golden
  checks) and `NativePool` (a separate file-per-segment DFS experiment,
  not used by the adapter).

## Device I/O (io_uring)

- One ring and one thread per device (`kvlog-dev<slot>`). The device file
  is registered (`IORING_REGISTER_FILES`, index 0). The thread starts
  every op that `pick` allows (read priority, write aging, read/write
  byte budgets of `max_inflight_bytes_per_device`, two ops per kind
  always), cuts each run into parts of at most `max_io` bytes (one
  READV/WRITEV SQE each), keeps up to the ring depth of parts in the
  kernel, submits each batch with one `io_uring_enter`, then reaps CQEs.
  A part's bytes leave the budget when it completes; the op completes
  with its last part (any error or short part fails the whole run, as a
  short run did).
- `max_io` is the largest request the device's block queue takes without
  a split: `min(max_sectors_kb, max_segments * 4 KiB)` from sysfs (an NVMe
  multipath head is read through its first path; a file through the
  queue holding it; none for tmpfs: runs stay whole). The block layer
  refuses to split a `REQ_NOWAIT` bio, so a larger request was punted to
  an io-wq worker; a part within it is issued inline from `io_uring_enter`.
- The ring depth is derived (`ring_depth`): both budgets in the smallest
  request a run makes (`object_span(1, align)`), capped by what the queue
  below holds (`nr_requests`; for a bio-based queue the budgets in
  `max_io` requests; 1 without a block queue) and io_uring's 32767. On a
  PM1743 (1023 tags) that is 1023, a ring of about 100 KiB of
  `RLIMIT_MEMLOCK`. `io_threads_per_device` no longer sets it: 0 still
  starts no I/O thread, any other value starts one.
- An eventfd read stays armed in the ring; `submit` and shutdown write the
  eventfd, so a new op starts while long runs are in flight.
- Results are classified as before: a short CQE fails every object of
  the run and counts as a device error (a short write leaves a torn
  record for the next dirty scan); a negative CQE is an error; `-EINTR`
  and `-EAGAIN` are resubmitted; consecutive errors fail the device at
  `fail_threshold`; a full device (no I/O) neither adds nor resets.
- Only runs use the ring. Superblock, clean marker, segment header,
  tombstone, scan and `read_payload` I/O stay synchronous `pread`/`pwrite`
  on the same fd, with aligned buffers. `write_run`/`read_run` (used by
  `NativeV4Device` and tests) share the run build and classification and
  issue them with `pwritev`/`preadv`.
- No SQPOLL (it burns a CPU; one `io_uring_enter` per batch costs
  microseconds against millisecond runs) and no IOPOLL (NVMe
  `poll_queues=0`), no registered buffers (`RLIMIT_MEMLOCK` 8 MiB).
- No knob and no fallback: if io_uring setup fails at open (for example
  `kernel.io_uring_disabled`), that device open fails with
  `io_uring setup failed on <path> (is io_uring disabled?)`, a failed slot
  like any other open error.
- `cargo test --release --no-default-features bench_ring -- --ignored
  --nocapture` compares the old path (`qd` threads of blocking
  `pwritev`/`preadv`) with the ring at `qd` runs in flight, O_DIRECT on a
  file in `target/`. File-backed numbers are not device evidence.

## Differences from the Python engine

- Sticky dirty: a device whose scan resynced past a torn record keeps its
  clean marker cleared at close until that segment is released, so the
  next open resyncs again. Python marks it clean and the next open loses
  the records after the torn one. Rust never writes the marker on drop, on
  a failed scan, or when the pool constructor aborts.
- `NativeV4Device.read_object` checks the header and payload hash and
  raises on a torn payload.

## Dependencies

Pinned exactly (licenses in native-port.md section 4): pyo3 0.24.2, libc
0.2.191, crc32fast 1.5.6, xxhash-rust 0.8.21, and io-uring 0.7.17
(tokio-rs, MIT OR Apache-2.0; pulls bitflags 2.13.2, MIT OR Apache-2.0).
io-uring is a thin, widely used binding of the kernel ABI (ring mmap,
memory barriers, opcode builders); raw libc syscalls would need the same
unsafe ring code written and reviewed here.

## Build and test

```bash
. "$HOME/.cargo/env"
export PYO3_PYTHON=/path/to/venv/bin/python
export LD_LIBRARY_PATH=$($PYO3_PYTHON -c 'import sysconfig;print(sysconfig.get_config_var("LIBDIR"))')
cargo test --no-default-features
cargo clippy --all-targets --no-default-features -- -D warnings
cargo fmt --check
maturin develop --release      # installs kvlog_native into the active venv
```

Tests use sparse files in temp dirs; the O_DIRECT tests use
`target/kvlog-odirect-test` and `target/kvlog-ring-test` because tmpfs
rejects O_DIRECT.
