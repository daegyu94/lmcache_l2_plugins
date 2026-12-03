# Rust port of kvlog: task brief

This brief follows `LMCache/lmcache_l2_plugins` PR #14. The kvlog engine is
rewritten in Rust once, then cut over; the Python engine is the oracle and
the product until the swap. After the swap there is one engine: no runtime
switch, no fallback, no Python engine beside it.

Read `docs/design/kvlog/native-port.md` (contract inventory, format, design,
test map) with this file at the start of every session.

## 0. Inputs

```text
PLUGINS_REPO  = /home/daegyu/workspace/lmcache_l2_plugins (fork)
LMCACHE_SRC   = /home/daegyu/workspace/LMCache (dev, 1f3b3a4732d9)
BENCH_ROOTS   = nvme-local | 15 Samsung P530F30T NVMe (30.7 TB each,
                PCIe Gen3 x4, 55 GB/s aggregate) | local raw devices and
                file images
PEER_HOSTS    = none
PRIVILEGED_OK = sudo -n nvme (smart/endurance logs), mdadm, sgdisk,
                mkfs on the 15 test drives only
WRITE_BUDGET  = 1 PiB per drive over the task
OS_DRIVE      = nvme1n1; never read, written, formatted, partitioned,
                mounted, or included in any command
```

If a required input changes, ask before continuing. The OS-drive rule has no
exception.

## 1. Goal and done criteria

The port is done when all four hold, each with evidence:

1. **Faster where software limits.** On the cells where the Python engine is
   software-limited (1 MiB store, per-object GIL work), Rust is better; it is
   never worse than Python on the measured matrix.
2. **Same behaviour.** Every contract item in `native-port.md` §1 is
   reproduced, including the PSP fallbacks, seq/tombstone merge, notification
   order, usage and status keys.
3. **Same connectivity.** The LMCache plugin loader, `--l2-adapter` JSON, the
   v4 on-disk format, pools written by either engine, eventfds, listing and
   status consumers, CI and e2e keep working.
4. **One engine.** The Python engine (`device.py`, `format.py`, the engine
   part of `adapter.py`) is deleted at the swap; nothing can select the
   engine.

## 2. Rules

- R1: on-disk format v4 is frozen. `format.py` is the reference. A Python
  release must reopen a Rust pool and vice versa.
- R2: the Python engine's answers are frozen in golden pools/fingerprints
  before the swap; Rust matches them.
- R3: never return wrong bytes. Validate length, identity, epoch, CRC and
  payload hash at the boundaries the Python engine validates them.
- R4: a task's buffers are untouched once its completion is visible.
- R5: no silent fallback to Python; a missing or wrong engine fails at
  import.
- R6: no new config knob unless the Python engine has it.
- R7: every performance claim comes from a result file on the real drives;
  a contradicting measurement wins over the hypothesis.
- R8: the OS drive rule (section 0) is absolute.
- R9: PRs open as drafts; no push or PR without the user's word. The repo
  has no agent PR policy, so follow PR #14: drafts, Signed-off-by, user
  approval.
- R10: stop and ask only when an input is missing, the Python behaviour is
  ambiguous, or an action is irreversible beyond the 15 test drives.

## 3. Work method

1. Freeze the oracle: run the Python engine on generated pools and crash
   seeds; store fingerprints and the live-set answers.
2. Port in slices (`native-port.md` §3.1): format+device, engine, shell,
   swap. Each slice carries its tests and its evidence.
3. Differential every slice against the oracle: same input, same live set,
   same notifications, same usage.
4. Real-device measurements after the engine is functionally equal; never
   tune against a single cell.
5. The swap deletes the Python engine in the same PR that wires the shell to
   Rust.

## 4. Validation

Pass the local gate in `PR_VALIDATION_RULES.md` before raising or updating a
PR. The gate is the evidence; CI is not the validator.
