#!/usr/bin/env bash
# kvlog-only backend lifecycle: sparse files stand in for NVMe devices.
set -euo pipefail
artifact_dir="${E2E_ARTIFACTS:-e2e-artifacts}"
mkdir -p "$artifact_dir"
dev_dir="$artifact_dir/kvlog-devices"

case "${1:-}" in
  start)
    mkdir -p "$dev_dir"
    devices=()
    for i in 0 1 2; do
      # 32 MiB of superblocks plus four 32 MiB segments per device.
      truncate -s 160M "$dev_dir/dev$i"
      devices+=("$(cd "$dev_dir" && pwd)/dev$i")
    done
    printf 'export KVLOG_DEVICES=%q\n' "$(IFS=,; echo "${devices[*]}")" > "$artifact_dir/backend.env"
    ;;
  logs)
    ls -ls "$dev_dir" > "$artifact_dir/kvlog-devices.txt" 2>&1 || true
    ;;
  stop)
    rm -rf "$dev_dir"
    ;;
  *)
    echo "Usage: $0 {start|logs|stop}" >&2
    exit 2
    ;;
esac
