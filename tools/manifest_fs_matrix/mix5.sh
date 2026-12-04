#!/bin/bash
# Every instance stores and reads all of 2 / 4 / 8 / 16 / 32 MiB objects at
# once (one worker per size, 128 MiB batches, reads across instances within
# a size): a server serving models of several chunk sizes. pNFS, CephFS,
# GlusterFS (replica 2 + arbiter); fs_native, nixl_store_dynamic,
# manifest_fs; 0/50/100 % stores, two blocks.
cd "$(dirname "$0")"
source env.sh
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "M5_${fs}_MOUNT=$?"
  $LMC_PY ratio.py --fs $fs-mix5 --srvstats $c --align $align --kinds fs_native,nixl_dyn,manifest_fs \
      --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 --size-kb 4096 --keys 32 --workers 5 \
      --mix-kb 2048,4096,8192,16384,32768 2>&1 | grep "^RATIO " | sed "s/^RATIO /M5 $fs /" | cut -c1-260
done
echo M5_ALL_DONE
