#!/bin/bash
# Each instance reads only what it stored: fs_native, manifest_fs and
# nixl_store pool mode (one pool per instance, no sharing) on pNFS, CephFS,
# GlusterFS; 0/50/100 % stores, 10 s cells, 2 blocks; 4 MiB objects and L1
# alignment (a NIXL pool page holds one object).
cd "$(dirname "$0")"
source env.sh
export LMC_NOFILE=65536
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster ;;
  esac
  echo "NP_${fs}_MOUNT=$?"
  $LMC_PY ratio.py --fs $fs-own --srvstats $srv --align 4194304 --kinds fs_native,manifest_fs,nixl_pool \
      --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 10 --read-own 2>&1 | grep -E "^RATIO " | cut -c1-200
  echo "NP_${fs}_DONE"
done
echo NP_ALL_DONE
