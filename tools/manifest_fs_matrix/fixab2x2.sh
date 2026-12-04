#!/bin/bash
# Rust connector a3c3d18 (log append on a log thread) on 2x2: deploy, then
# pNFS and CephFS scenarios + MP on Rust, and Python vs Rust on pNFS:
# 4 in flight (0/50/100 % stores), 16 in flight (50 % and 100 % stores),
# 2 blocks each, alternating; then the pNFS live-set sweep on Rust.
cd "$(dirname "$0")"
source env.sh
SRC=${LMC_STAGE:?set LMC_STAGE}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "\n" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || { echo FX_DEPLOY_FAILED; exit 1; }
for h in $OTHERS; do rsync -az --delete --exclude __pycache__ $SRC $h:$DST || { echo FX_DEPLOY_FAILED $h; exit 1; }; done
echo FX_DEPLOYED
for fs in pnfs ceph; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
  esac
  echo "FX_${fs}_MOUNT=$?"
  LMC_AGENT=rust_agent.py $LMC_PY scen.py --fs $fs-rustfx --counters $c --scen probe,1,2,3,5,6,7,7b; echo "FXSCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  LMC_ADAPTER=ManifestFsNativeL2Adapter $LMC_PY mp.py --fs $fs-rustfx; echo "FXMP_${fs}_EXIT=$?"
  [ $fs = ceph ] && continue
  for b in 0 1; do
    for cl in ManifestFsL2Adapter ManifestFsNativeL2Adapter; do
      [ $b = 1 ] && cl=$( [ $cl = ManifestFsL2Adapter ] && echo ManifestFsNativeL2Adapter || echo ManifestFsL2Adapter )
      MFS_CLASS=$cl $LMC_PY ratio.py --fs $fs-fx-$cl-b$b --srvstats $c --align $align --kinds manifest_fs \
          --fracs 0,0.5,1 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /FX4 $fs $cl b$b /" | cut -c1-160
      MFS_CLASS=$cl $LMC_PY ratio.py --fs $fs-fxw16-$cl-b$b --srvstats $c --align $align --kinds manifest_fs \
          --workers 16 --fracs 0.5,1 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /FX16 $fs $cl b$b /" | cut -c1-160
    done
  done
  MFS_CLASS=ManifestFsNativeL2Adapter $LMC_PY capsweep.py --fs $fs-capfx-ManifestFsNativeL2Adapter --align 1048576 --sizes 8,128 2>&1 | grep "^CAP " | cut -c1-120
done
echo FX_DONE
