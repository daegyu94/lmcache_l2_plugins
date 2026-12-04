#!/bin/bash
# Is RETRIEVE slower on manifest_fs because it queues on the server's one
# STORE/RETRIEVE thread (LMCache default --max-workers 1)? PR-configuration
# replay on pNFS at 1 and 4 workers, fs_native and manifest_fs, two blocks.
cd "$(dirname "$0")"
source env.sh
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "WK_pnfs_MOUNT=$?"
for b in 0 1; do
  for w in 1 4; do
    $LMC_PY replay.py --fs pnfs-wk$w-b$b --kinds fs_native,manifest_fs --max-workers $w 2>&1 \
        | grep "^REPLAY " | sed "s/^REPLAY /WK w$w b$b /" | cut -c1-400
  done
done
echo WK_ALL_DONE
