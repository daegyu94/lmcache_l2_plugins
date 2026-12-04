#!/bin/bash
# The default open_segments 16 plugin (LMC_STAGE) on every host; the store/load
# sweep for fs_native and manifest_fs (2 blocks), then the scenarios and MP servers.
cd "$(dirname "$0")"
source env.sh
SRC=${LMC_STAGE:?set LMC_STAGE}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "\n" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || { echo R16_DEPLOY_FAILED; exit 1; }
for h in $OTHERS; do rsync -az --delete --exclude __pycache__ $SRC $h:$DST || { echo R16_DEPLOY_FAILED $h; exit 1; }; done
for h in local $OTHERS; do
  c="grep -q 'open_segments: int = 16' $DST/manifest_fs/adapter.py"
  if [ $h = local ]; then bash -c "$c"; else ssh -T $h "$c"; fi || { echo R16_DEPLOY_FAILED $h; exit 1; }
done
echo R16_DEPLOYED
mnt() {
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $1 in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster; align=4096 ;;
  esac
}
for fs in pnfs ceph gluster; do
  mnt $fs; echo "R16_${fs}_MOUNT"
  $LMC_PY ratio.py --fs $fs-seg16 --srvstats $srv --align $align --kinds fs_native,manifest_fs --blocks 2 \
      | grep -E "^RATIO" | cut -c1-200
  echo "R16_${fs}_RATIO_DONE"
done
for fs in pnfs ceph gluster; do
  mnt $fs
  c=$srv; [ $fs = pnfs ] && c=lattice
  $LMC_PY scen.py --fs $fs-seg16 --counters $c --scen probe,1,2,3,5,6,6l,7,7b,ops; echo "R16SCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-seg16; echo "R16MP_${fs}_EXIT=$?"
done
echo R16_ALL_DONE
