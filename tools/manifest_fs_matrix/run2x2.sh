#!/bin/bash
# 2 hosts x 2 nodes (local.env): e042ae0 Rust vs Python. CephFS first, pNFS last.
cd "$(dirname "$0")"; source env.sh
W=$WORK
export LMC_STAGE=$W/mfs-rust-zc-stage/lmcache_l2_plugins
bash rustval2x2.sh > $W/rv2x2.log 2>&1
bash rustperf2x2.sh > $W/rp2x2.log 2>&1
for fs in ceph pnfs; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  sudo bash $fs.sh mount >/dev/null 2>&1; c=ceph; [ $fs = pnfs ] && c=lattice
  $LMC_PY scen.py --fs $fs-prA2 --counters $c --scen probe,1,2,3,5,6,6l,7,7b,ops; echo "PRA_SCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-prA2; echo "PRA_MP_${fs}_EXIT=$?"
done > $W/prA2x2.log 2>&1
echo RUN2X2_DONE
