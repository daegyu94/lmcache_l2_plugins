#!/bin/bash
# Repeated kill -9 of a manifest_fs owner during stores on CRASH_FS (nfs,
# pnfs, ceph or gluster), CRASH_ITERS iterations (crashinj.py): wrong bytes
# (owner after restart, readers during and after), lost acknowledged stores,
# restart and reader catch-up times. CRASH_ARGS: extra crashinj.py options
# (e.g. --no-sync).
cd "$(dirname "$0")"
source env.sh
fs=${CRASH_FS:?set CRASH_FS=nfs, pnfs, ceph or gluster}
trap 'echo CI_ALL_DONE' EXIT
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash $fs.sh mount >/dev/null 2>&1; echo "CI_${fs}_MOUNT=$?"
$LMC_PY crashinj.py --fs $fs-crashinj --iters ${CRASH_ITERS:-30} $CRASH_ARGS 2>&1 \
    | grep -E "^CI" | sed "s/^\(CI[A-Z_]*\) /\1 $fs /" | cut -c1-3000
