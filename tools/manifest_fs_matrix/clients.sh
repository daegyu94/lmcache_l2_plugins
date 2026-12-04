#!/bin/bash
# Is the replay client the bottleneck? Request p50 is about 100 ms for both
# adapters although manifest_fs's lookup is 50 ms shorter: the time reappears
# in RETRIEVE and STORE. PR-configuration replay on pNFS with 2 and 8 client
# threads per server, fs_native and manifest_fs, two blocks.
cd "$(dirname "$0")"
source env.sh
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "CL_pnfs_MOUNT=$?"
for b in 0 1; do
  for t in 2 8; do
    $LMC_PY replay.py --fs pnfs-cl$t-b$b --kinds fs_native,manifest_fs --threads $t 2>&1 \
        | grep "^REPLAY " | sed "s/^REPLAY /CL t$t b$b /" | cut -c1-120
  done
done
echo CL_ALL_DONE
