# kvlog_native

Native segment-log connector for the kvlog LMCache L2 adapter. It follows
the same shape as `rust/raw_block` in LMCache: a PyO3 cdylib consumed by a
thin Python shell (`lmcache_l2_plugins/kvlog/connector.py`).

Status: stage 1 (buffered file I/O, format v4 records). O_DIRECT, the
native index, and eviction move in later stages; see
`docs/design/kvlog/rust_port.md`.

## Layout

```
<pool dir>/
  super             text metadata + crc32 + clean-shutdown flag
  log               append-only segment open/release manifest
  segment.<idx>     16 KiB segment header + object/tombstone records
```

A segment file is append-only. Object records are a 4 KiB header (identity,
gang, payload xxh3-64, seq, storage key, crc32) followed by the payload,
padded to the alignment. Tombstones are 4 KiB `KVLOGDL1` headers with the
delete seq. Recovery keeps the highest-seq record per identity; a tombstone
winner stays deleted.

## Build

The node used for the first implementation had no Rust toolchain, so the
crate was authored but not built there. On a machine with Rust:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
. "$HOME/.cargo/env"
pip install maturin
cd rust/kvlog_native
maturin develop --release      # installs kvlog_native into the active venv
cargo test                     # header/record unit tests (no extension module)
```

## Python use

```python
from lmcache_l2_plugins.kvlog.connector import KvlogNativePool

pool = KvlogNativePool("/mnt/dfs/namespace/pools/server1", "kvbench",
                       1 << 30, 64, 16 << 10, format_if_empty=True)
records = pool.scan()
seg, off, epoch = pool.allocate(1 << 20)
pool.write_object(seg, off, epoch, seq=1, ident=ident, gang=gang,
                  storage_key=key, payload=payload)
data = pool.read_object(seg, off, len(payload))
pool.flush()
```

`connector.py` raises `ImportError` with the build instruction when the
extension is missing. The Python tests skip the native path in that case.

## Stage roadmap

1. Buffered segment-file I/O and scan (this crate).
2. O_DIRECT with aligned buffers, io_uring optional, clean-marker resync.
3. Native index, gang table, reclaim, tombstones.
4. DFS deployment (CephFS/GlusterFS/pNFS); buffered fallback where O_DIRECT
   is unsupported; single-writer pool lease documented.
