#!/bin/bash
# Corruption injection on BITERR_FS (nfs, pnfs, ceph or gluster): fs_native,
# nixl_store_dynamic, nixl_store pool mode and manifest_fs; per corruption
# kind, objects of BITERR_KB KiB (default 8 MiB) stored by n1, modified on the
# filesystem with no process open, reloaded and compared (biterr.py).
# Result lines: "BE <adapter> <kind> {...}", "BE_KIND ...", "BE_SUMMARY ...".
cd "$(dirname "$0")"
source env.sh
export LMC_NOFILE=65536
fs=${BITERR_FS:?set BITERR_FS=nfs, pnfs, ceph or gluster}
trap 'echo BE_ALL_DONE' EXIT
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash $fs.sh mount >/dev/null 2>&1; echo "BE_${fs}_MOUNT=$?"
$LMC_PY biterr.py --fs $fs-biterr --kinds ${BITERR_KINDS:-fs_native,nixl_dyn,nixl_pool,manifest_fs} \
    --size-kb ${BITERR_KB:-8192} --n ${BITERR_N:-210} --n-mfs ${BITERR_N_MFS:-1002} 2>&1 \
    | grep -E "^BE" | sed "s/^\(BE[A-Z_]*\) /\1 $fs /" | cut -c1-2000
