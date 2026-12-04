#!/bin/bash
# replay.py on pNFS, CephFS and GlusterFS.
cd "$(dirname "$0")"
source env.sh
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1 ;;
  esac
  echo "REPLAY_${fs}_MOUNT=$?"
  $LMC_PY replay.py --fs $fs
  echo "REPLAY_${fs}_DONE"
done
