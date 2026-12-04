#!/bin/bash
# Own-index size and store stalls: Python engine (merged 9cd404b) against
# PR #14's Rust engine at 256k and 1M entries per pool (64 KiB objects, four
# pools filling at once, pNFS). CPython's cyclic GC scans the Python index's
# per-key objects; capsweep's fill_store_ms (p50, p99, max) and lookups show
# the stalls.
cd "$(dirname "$0")"
source env.sh
: "${PR14_STAGE:?}" "${MERGED_STAGE:?}"
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "GCT_pnfs_MOUNT=$?"
for v in py rs; do
  LMC_STAGE=$([ $v = rs ] && echo $PR14_STAGE || echo $MERGED_STAGE) bash deploy.sh >/dev/null || { echo GCT_DEPLOY_FAILED; exit 1; }
  $LMC_PY capsweep.py --fs pnfs-gct-$v --size-kb 64 --sizes 16,64 --align 1048576 2>&1 \
      | grep "^CAP " | sed "s/^CAP /GCT $v /" | cut -c1-3000
done
LMC_STAGE=$MERGED_STAGE bash deploy.sh >/dev/null && echo GCT_MERGED_RESTORED
echo GCT_ALL_DONE
