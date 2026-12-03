# Local PR validation rules: Rust port of kvlog

Companion to `NATIVE_PORT_INSTRUCTIONS.md`. That file says what to build and
what done means; this file says what must be proven before a PR is raised or
updated. The port is one rewrite and one cutover; the swap carries the risk.

## 0. Inputs

```text
AUTO_OPEN_DRAFT = no      # push/open only with the user's word
PR_LINE_BUDGET  = 1500    # per PR, excluding generated/lock/fixture files
VERIFIER        = a fresh agent session that did not write the change
SHADOW_HOURS    = 24      # wall-clock soak for the swap PR
```

Precedence: the user's CLAUDE.md/AGENTS.md, then the port brief, then this
file.

## 1. Gates

Each gate is evidence, not a checklist claim. Record command, date, and the
result file path.

### F1 Test map

Every Python engine test is kept, ported or retired with a reason
(`native-port.md` §2). The kept set passes on the Rust engine.

### F2 Oracle and golden

The Python engine's answers are frozen before the swap:

- clean, rotated/evicted, delete/tombstone and crash-tail pools;
- a torn-header pool (resync) and a clean-marker-present pool;
- per-identity winners (seq, is_delete, length, seg, off, storage key hash);
- per-segment `(epoch, deletes, min_seq, max_seq, delete_seq_max)`.

Rust `scan` and recovery match every golden answer. Today
`tests/kvlog/test_native_v4.py` does the single-pool check; the full corpus
is required for F2.

### F3 Crash and power loss

Kill the writer at: during store, after the record, during delete, after the
tombstone, during release, during the clean marker. Reopen with both engines
and compare the live set and the payloads. A crash must never serve a torn
payload; tombstones must survive.

### F4 Blocked I/O and seams

Stalled worker, full device, short write, failing listener, failing
invalidation, tombstone write failure. Same completions and statuses as
Python.

### F5 Soak

A `SHADOW_HOURS` soak with continuous store/lookup/load/delete at capacity
pressure, no lost completions, no unbounded usage drift, no resurrection.

### C1-C7 Compatibility

- C1 plugin loader and `--l2-adapter` JSON unchanged;
- C2 on-disk v4 cross-read: Python pool read by Rust and Rust pool read by
  the last Python release (rollback);
- C3 eventfds, listeners, notification order;
- C4 status and listing keys;
- C5 e2e (`tests/kvlog`, `.github/e2e/kvlog`);
- C6 package build (pure-Python plugin wheel plus engine extra);
- C7 one engine: after the swap no Python engine module, no engine switch,
  a missing engine fails at import.

### P1-P3 Performance

Real-device evidence on the 15 drives: E1 (store/load, 1 MiB to 80 MiB),
E2 (short prefixes), E6 (open-loop cp0/0.5/0.9), and the mixed sweep.
Rust must be never worse than Python on the matrix and better on the
software-limited cells. Every loss is reported.

### Q1-Q4 Quality

- Q1 `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check`;
  `undocumented_unsafe_blocks = "deny"`.
- Q2 ASan/TSan when the toolchain allows.
- Q3 panics caught at every worker and FFI boundary; tested by injection.
- Q4 dependencies pinned exactly, licenses recorded.

## 2. PR rules

- Draft PRs only; a human marks ready.
- Every commit carries `Signed-off-by`.
- Stay under the line budget; split by slice.
- No push or PR without the user's word; no posting to external services
  without explicit approval.
- The PR carries its evidence paths; CI is not the validator.

## 3. Current status

- Oracle: the Python kvlog engine is complete and measured; golden v4
  single-pool test passes (`tests/kvlog/test_native_v4.py`).
- Rust: stage 1 (format v4, device log, scan, allocate, write/read, release,
  clean marker) compiles and passes its unit tests; the full engine, golden
  corpus, differential, crash/soak and real-device port measurements are
  not done.
- The swap is not started; Python remains the product.
- e2e is blocked in this environment: LMCache v0.5.9rc3's `lmcache server`
  lacks `--http-port`/`--l2-adapter` and the generated gRPC bindings; the
  shared e2e harness needs a newer LMCache checkout. This is an environment
  mismatch, not a kvlog failure; the unit and golden tests cover the adapter.
- Clippy (`-D warnings`) and rustfmt are clean; 105 Python tests pass.
