#!/bin/bash
# Final plugin (background rotation, streaming reader rebuild, DROP sync, load
# gate) on every host, then the scenarios, the MP servers and the live-set
# sweep on pNFS, CephFS and GlusterFS.
cd "$(dirname "$0")"
source env.sh
# Copy the plugin staged in LMC_STAGE (on this host) over LMC_PYTHONPATH's on every node host.
SRC=${LMC_STAGE:?set LMC_STAGE to the staged lmcache_l2_plugins directory}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "
" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || { echo "FV_DEPLOY_FAILED local"; exit 1; }
for h in $OTHERS; do
  rsync -az --delete --exclude __pycache__ $SRC $h:$DST || { echo "FV_DEPLOY_FAILED $h"; exit 1; }
done
for h in local $OTHERS; do
  c="grep -q BACKGROUND_ROTATE_KEYS $DST/manifest_fs/pool.py"
  if [ $h = local ]; then bash -c "$c"; else ssh -T $h "$c"; fi || { echo "FV_DEPLOY_FAILED $h"; exit 1; }
done
echo "FV_DEPLOYED $(md5sum $SRC/manifest_fs/pool.py | cut -c1-12)"
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=1048576 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  $LMC_PY scen.py --fs $fs-final --counters $c --scen probe,1,2,3,5,6,6l,7,7b,ops; echo "FVSCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-final; echo "FVMP_${fs}_EXIT=$?"
  $LMC_PY capsweep.py --fs $fs-final --align $align; echo "FVCAP_${fs}_DONE"
done
echo "FV_ALL_DONE"
