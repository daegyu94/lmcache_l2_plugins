#!/bin/bash
# Final Rust build (b12bffd) on 2x2: deploy, then scenarios + MP on the Rust
# connector for pNFS, CephFS and GlusterFS (correctness only).
cd "$(dirname "$0")"
source env.sh
SRC=${LMC_STAGE:?set LMC_STAGE}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "\n" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || { echo FN_DEPLOY_FAILED; exit 1; }
for h in $OTHERS; do rsync -az --delete --exclude __pycache__ $SRC $h:$DST || { echo FN_DEPLOY_FAILED $h; exit 1; }; done
echo FN_DEPLOYED
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "FN_${fs}_MOUNT=$?"
  LMC_AGENT=rust_agent.py $LMC_PY scen.py --fs $fs-rustfin --counters $c --scen probe,1,2,3,5,6,7,7b; echo "FNSCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  LMC_ADAPTER=ManifestFsNativeL2Adapter $LMC_PY mp.py --fs $fs-rustfin; echo "FNMP_${fs}_EXIT=$?"
done
echo FN_DONE
