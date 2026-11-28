#!/usr/bin/env bash
# posix_dfs backend lifecycle: a namespace directory on the runner's local disk.
set -euo pipefail
artifact_dir="${E2E_ARTIFACTS:-e2e-artifacts}"
mkdir -p "$artifact_dir"
root_file="$artifact_dir/posix-dfs-root"

case "${1:-}" in
  start)
    root=$(mktemp -d "${TMPDIR:-/tmp}/posix-dfs-e2e.XXXXXX")
    printf '%s\n' "$root" > "$root_file"
    printf 'export POSIX_DFS_ROOT=%q\n' "$root" > "$artifact_dir/backend.env"
    ;;
  logs)
    if [[ -f "$root_file" ]]; then
      ls -lR "$(cat "$root_file")" > "$artifact_dir/posix-dfs-tree.txt" 2>&1 || true
    fi
    ;;
  stop)
    if [[ -f "$root_file" ]]; then
      rm -rf -- "$(cat "$root_file")"
      rm -f -- "$root_file"
    fi
    ;;
  *)
    echo "Usage: $0 {start|logs|stop}" >&2
    exit 2
    ;;
esac
