#!/bin/bash
# Why manifest_fs loads (many concurrent reads of few segment files) trail
# fs_native's (one file per object) on GlusterFS and pNFS: raw O_DIRECT reads
# of the same bytes in 1..64 files, then manifest_fs load-only with 4 (default)
# vs 16 open segments per pool. usage: readpath.sh <gluster|pnfs|ceph>
cd "$(dirname "$0")"
source env.sh
fs=$1
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
case $fs in
  pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice; align=1048576 ;;
  ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph; align=4194304 ;;
  gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster; align=4096 ;;
esac
echo "RP_${fs}_MOUNT=$?"
d=$LMC_MNT/n1/rawread_$$
mkdir -p $d
nx() { bash nx.sh 1 "$@"; }
nx $LMC_PY rawread.py $d --n 256 --size-mb 4 --threads 64 --rounds 3 --segs 1,4,16,64 | sed "s/^/RAWREAD $fs /"
rm -rf $d
for w in 4 16; do
  MFS_WORKERS=$w $LMC_PY ratio.py --fs $fs-readpath-w$w --srvstats $srv --align $align \
      --kinds manifest_fs --fracs 0 --blocks 2 --no-repeat
done
echo "RP_${fs}_DONE"
