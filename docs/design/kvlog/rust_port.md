# kvlog Rust transition

Status: design and scaffolding (2026-12-03). The Python adapter is the
reference implementation; this note defines the Rust connector that follows
LMCache's current direction (thin Python shell, native connector).

## 1. Target shape

```
LMCache server
  │  plugin load (no LMCache core change)
  ▼
KvlogNativeL2Adapter        Python, thin shell (connector.py)
  │  key strings, L1 buffer addresses, layout fingerprint, policy config
  ▼
kvlog_native (_native)      Rust connector, pyo3 cdylib
  │  O_DIRECT file I/O, segment log, recovery scan, tombstones
  ▼
POSIX DFS (CephFS, GlusterFS, pNFS, local XFS)
  namespace/pools/<server>/
    super                   pool metadata (format version, geometry, state)
    log                     append-only segment epoch/allocation manifest
    segment.<idx>           append-only object/tombstone records
```

The Python shell keeps only the L2AdapterInterface plumbing, the placement
policy (it sees the lookup rows and chain hints), and listener/eventfd
dispatch. The Rust connector owns every on-disk byte, the segment state
machine, recovery, and the per-device I/O threads.

## 2. What stays in Python and what moves to Rust

| Component | Python reference | Rust target |
|---|---|---|
| L2 API, task ids, eventfds, listeners | adapter.py | Python (thin) |
| PSP placement, chain hints, gang hash | adapter.py | Python, passed as a plan |
| Segment headers, object/tombstone records | format.py, device.py | Rust |
| O_DIRECT open/read/write, run coalescing | device.py | Rust |
| Recovery scan, torn-record resync, clean marker | device.py | Rust |
| Segment allocation, release/invalidate | device.py | Rust |
| Index, eviction policy, quota | adapter.py | Staged: Python first, Rust later |

The staged split keeps the Python policy testable and lets the Rust port
replace the I/O path first (the same way `rust/raw_block` provides a native
`RawBlockDevice` used by the Python adapter).

## 3. On-disk format

The Rust connector keeps the v4 semantics of the Python adapter:

- `super`: magic `KVLOGNS1`, format version (v4 record semantics), pool
  name, segment bytes, segment count, align bytes, CRC32.
- `log`: append-only records `(segment, epoch, state, crc32)` used for a
  fast manifest; `scan` verifies it against the segment headers and falls
  back to a full scan if it is stale.
- `segment.<idx>`: a 16 KiB segment header (magic, epoch, segment index,
  CRC32) followed by records. An object record is a 4 KiB header (magic,
  seq, epoch, payload length, 16-byte identity, gang, payload xxh3-64, key
  length, storage key, CRC32) plus the payload padded to the alignment. A
  tombstone record is a 4 KiB `KVLOGDL1` header with no payload/key.
- A clean-shutdown marker lives in `super`; a clean close lets `scan` stop
  at the first stale record instead of resynchronizing.

The file-per-segment layout is the DFS-friendly form of the Python adapter's
in-place segment log. It avoids raw-device assumptions, lets the DFS own
replication/placement, and gives each segment an independent object.

## 4. PyO3 surface (minimal)

```
class NativePool:
    def __init__(pool_dir, pool_name, segment_bytes, segments, align,
                 format_if_empty, use_odirect)
    def scan() -> list[tuple[seg, epoch, is_delete, ident, seq,
                             payload_len, off]]
    def allocate(span, deletes: int) -> tuple[seg, off, epoch]
    def write_object(seg, off, epoch, seq, ident, gang, storage_key,
                     payload: buffer) -> None
    def write_tombstones(seg, off, epoch, items: list[(ident, seq)]) -> None
    def read_object(seg, off, length) -> buffer
    def release(seg) -> None
    def flush() -> None
    def stats() -> dict
```

The Python shell builds a run of objects (placement, headers) and calls the
pool; the Rust side refuses a write that would cross a segment, checks the
alignment, and never holds the GIL during the syscall.

## 5. Migration stages

1. **Native device backend.** Implement `segment.<idx>` open/scan/write/
   read/release in Rust; Python keeps the current index and policy. Validate
   with the existing file-backed tests through a `use_native` flag.
2. **Native recovery and tombstones.** Move scan, clean marker, seq/tombstone
   merge, and reclaim barriers into Rust; the Python index is rebuilt from
   `scan`.
3. **Native index and eviction.** Move the index, gang table, quota, and
   reclaim loop into Rust; the Python shell becomes the L2 API adapter.
4. **DFS deployment.** Run the same crate on CephFS/GlusterFS/pNFS; O_DIRECT
   falls back to buffered I/O where the DFS does not support it.

## 6. Build and test

The reference `rust/raw_block` uses maturin:

```
rust/kvlog_native/pyproject.toml   (build-backend = maturin)
rust/kvlog_native/Cargo.toml       (pyo3, libc, crc32fast, xxhash-rust)
maturin develop --release
cargo test --no-default-features
```

The current node has no `cargo`/`rustc`/`maturin`; the crate must be built on
a machine with the Rust toolchain, or after installing it. The Python tests
skip the native path when `kvlog_native` is not importable.

## 7. Risks

- O_DIRECT on a DFS may be unsupported or have different alignment rules;
  the connector must detect and fall back to buffered I/O.
- A DFS namespace is shared, so segment ownership and the `log` manifest need
  an atomic append/lease protocol; one writer per pool directory is assumed
  first, with a documented single-writer constraint.
- `fsync`/durability semantics differ per DFS; the clean marker and tombstone
  ordering assume the Python adapter's write-through model.
- The Rust index must reproduce the Python seq/tombstone and gang-closure
  rules exactly; the format version cannot drift between the two.
- Performance porting must be measured, not assumed: the Python bottleneck is
  per-object work and the GIL, which a native connector can remove, but DFS
  round trips can dominate.
