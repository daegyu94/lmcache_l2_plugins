#!/bin/bash
# Rust vs Python store-only on pNFS, 16 batches in flight, log sync on and off:
# does the Rust owner thread serialize placement behind the log sync?
cd "$(dirname "$0")"
source env.sh
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "SA_MOUNT=$?"
for sync in 1 0; do
  for b in 0 1; do
    for cl in ManifestFsL2Adapter ManifestFsNativeL2Adapter; do
      [ $b = 1 ] && cl=$( [ $cl = ManifestFsL2Adapter ] && echo ManifestFsNativeL2Adapter || echo ManifestFsL2Adapter )
      MFS_SYNC=$sync MFS_CLASS=$cl $LMC_PY ratio.py --fs pnfs-sa$sync-$cl-b$b --srvstats lattice --align 1048576 --kinds manifest_fs \
          --workers 16 --fracs 1 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /SA sync$sync $cl b$b /" | cut -c1-200
    done
  done
done
MFS_CLASS=ManifestFsNativeL2Adapter $LMC_PY capsweep.py --fs pnfs-cap2-ManifestFsNativeL2Adapter --align 1048576 --sizes 8,128 2>&1 | grep "^CAP " | cut -c1-200
echo SA_DONE
