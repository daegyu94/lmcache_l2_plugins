# kvlog server e2e

kvlog needs no external service. Its service script creates three sparse
files that stand in for NVMe devices, and the test runs a real LMCache server
on them with `use_odirect: false`, so any Linux runner can execute it. The
existence probe reads object headers straight from the files, independently
of the adapter's index and of LMCache's L1.

## Run

After preparing the Python environment as described in [the shared guide](index.md),
run from the repository root:

```bash
export E2E_ARTIFACTS="$PWD/e2e-artifacts"
bash .github/e2e/kvlog/service.sh start
source "$E2E_ARTIFACTS/backend.env"
bash .github/e2e/common_scripts/run.sh .github/e2e/kvlog
bash .github/e2e/kvlog/service.sh logs
bash .github/e2e/kvlog/service.sh stop
```

`start` writes `KVLOG_DEVICES`, a comma-separated list of the device files,
to `backend.env`. `stop` deletes the files.

The e2e does not cover O_DIRECT or real block devices. Those paths are
covered by the unit tests (`tests/kvlog`) and by the hardware evaluation in
`docs/design/kvlog/`.
