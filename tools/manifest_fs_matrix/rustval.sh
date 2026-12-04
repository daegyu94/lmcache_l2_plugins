#!/bin/bash
# The Rust connector (ManifestFsNativeL2Adapter) on the cluster: deploy the
# checkout in LMC_STAGE (with lmcache_l2_plugins/manifest_fs/_native built),
# then per filesystem the scenarios through rust_agent.py, the MP servers on the
# native adapter, and a Python vs Rust store/load sweep (2 blocks, alternating).
cd "$(dirname "$0")"
source env.sh
SRC=${LMC_STAGE:?set LMC_STAGE}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "\n" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || { echo RV_DEPLOY_FAILED; exit 1; }
for h in $OTHERS; do rsync -az --delete --exclude __pycache__ $SRC $h:$DST || { echo RV_DEPLOY_FAILED $h; exit 1; }; done
for h in local $OTHERS; do
  c="ls $DST/manifest_fs/_native*.so >/dev/null && grep -q ManifestFsNativeL2Adapter $DST/manifest_fs/__init__.py"
  if [ $h = local ]; then bash -c "$c"; else ssh -T $h "$c"; fi || { echo RV_DEPLOY_FAILED $h; exit 1; }
done
echo RV_DEPLOYED
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "RV_${fs}_MOUNT=$?"
  LMC_AGENT=rust_agent.py $LMC_PY scen.py --fs $fs-rust --counters $c --scen probe,1,2,3,5,6,7,7b; echo "RVSCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  LMC_ADAPTER=ManifestFsNativeL2Adapter $LMC_PY mp.py --fs $fs-rust; echo "RVMP_${fs}_EXIT=$?"
  for b in 0 1; do
    for cl in ManifestFsL2Adapter ManifestFsNativeL2Adapter; do
      [ $b = 1 ] && cl=$( [ $cl = ManifestFsL2Adapter ] && echo ManifestFsNativeL2Adapter || echo ManifestFsL2Adapter )
      MFS_CLASS=$cl $LMC_PY ratio.py --fs $fs-$cl-b$b --srvstats $c --align $align --kinds manifest_fs \
          --fracs 0,0.5,1 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /RV $fs $cl b$b /" | cut -c1-240
    done
  done
  echo "RV_${fs}_DONE"
done
echo RV_ALL_DONE
