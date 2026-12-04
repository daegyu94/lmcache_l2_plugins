#!/bin/bash
# open_segments 4 vs 16 (num_workers 4) on pNFS, CephFS, GlusterFS: 0, 50 and
# 100 % store mixes, two blocks, alternating order; deploys LMC_STAGE first.
cd "$(dirname "$0")"
source env.sh
SRC=${LMC_STAGE:?set LMC_STAGE}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "\n" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || { echo SS_DEPLOY_FAILED; exit 1; }
for h in $OTHERS; do rsync -az --delete --exclude __pycache__ $SRC $h:$DST || { echo SS_DEPLOY_FAILED $h; exit 1; }; done
for h in local $OTHERS; do
  c="grep -q open_segments $DST/manifest_fs/adapter.py"
  if [ $h = local ]; then bash -c "$c"; else ssh -T $h "$c"; fi || { echo SS_DEPLOY_FAILED $h; exit 1; }
done
echo SS_DEPLOYED
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster; align=4096 ;;
  esac
  echo "SS_${fs}_MOUNT=$?"
  for b in 0 1; do
    for o in 4 16; do
      [ $b = 1 ] && o=$((20 - o))
      MFS_OPEN_SEGMENTS=$o $LMC_PY ratio.py --fs $fs-seg$o-b$b --srvstats $srv --align $align \
          --kinds manifest_fs --fracs 0,0.5,1 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /SS $fs o$o b$b /" | cut -c1-220
    done
  done
  echo "SS_${fs}_DONE"
done
echo SS_ALL_DONE
