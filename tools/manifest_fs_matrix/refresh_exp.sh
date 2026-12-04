#!/bin/bash
# refresh_exp.py on pNFS, CephFS and GlusterFS.
cd "$(dirname "$0")"
source env.sh
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph; align=1048576 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster; align=4096 ;;
  esac
  echo "REF_${fs}_MOUNT=$?"
  $LMC_PY refresh_exp.py --fs $fs --srvstats $srv --align $align
  echo "REF_${fs}_DONE"
done
