#!/bin/bash
# A/B of manifest_fs load_priority (loads first) on pNFS, CephFS, GlusterFS:
# 20 % and 50 % store mixes at 4 and 16 batches in flight per instance, two
# blocks, gate on and off alternating. Deploys the plugin staged in LMC_STAGE to
# every host first (the newer plugin with the option).
cd "$(dirname "$0")"
source env.sh
# Copy the plugin staged in LMC_STAGE (on this host) over LMC_PYTHONPATH's on every node host.
SRC=${LMC_STAGE:?set LMC_STAGE to the staged lmcache_l2_plugins directory}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "
" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || { echo "LP_DEPLOY_FAILED local"; exit 1; }
for h in $OTHERS; do
  rsync -az --delete --exclude __pycache__ $SRC $h:$DST || { echo "LP_DEPLOY_FAILED $h"; exit 1; }
done
for h in local $OTHERS; do
  c="grep -q 'class LoadFirst' $DST/manifest_fs/pool.py && grep -q 'listing the directory refreshes' $DST/manifest_fs/peers.py"
  if [ $h = local ]; then bash -c "$c"; else ssh -T $h "$c"; fi || { echo "LP_DEPLOY_FAILED $h"; exit 1; }
done
echo "LP_DEPLOYED $(md5sum $SRC/manifest_fs/pool.py | cut -c1-8)"
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster; align=4096 ;;
  esac
  echo "LP_${fs}_MOUNT=$?"
  for w in 4 16; do
    for b in 0 1; do
      for lp in 1 0; do
        [ $b = 1 ] && lp=$((1 - lp))
        MFS_LOAD_PRIORITY=$lp $LMC_PY ratio.py --fs $fs-lp$lp-w$w-b$b --srvstats $srv --align $align \
            --kinds manifest_fs --workers $w --fracs 0.2,0.5 --blocks 1 --no-repeat
      done
    done
  done
  echo "LP_${fs}_DONE"
done
# Correctness of the deployed plugin (load gate, own-load threads, super
# lookup retry) on every filesystem: the scenarios and the MP servers.
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster ;;
  esac
  $LMC_PY scen.py --fs $fs-newcode --counters $c --scen probe,1,2,3,5,6,6l,7,7b,ops; echo "NEWSCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-newcode; echo "NEWMP_${fs}_EXIT=$?"
done
echo "LP_ALL_DONE"
