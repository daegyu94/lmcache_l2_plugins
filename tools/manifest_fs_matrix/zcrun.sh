#!/bin/bash
# After the pre-fix Rust run: keep its logs, deploy the zero-copy build
# (LMC_STAGE), then: Rust validation + Python vs Rust A/B, 16 in flight and
# live-set comparison, object sizes, replay + eviction + soak (Rust), and the
# Python adapter's scenarios on the same build (PR A).
cd "$(dirname "$0")"
source env.sh
W=$WORK
if [ -z "${ZC_RESTART:-}" ]; then
  until grep -aq RV_ALL_DONE $W/rustval.log; do sleep 30; done
  mv $W/rustval.log $W/rustval-prefix.log
  for d in $LMC_LOGS/*-rust $LMC_LOGS/*-ManifestFs*; do [ -d "$d" ] && mv "$d" "$d-prefix"; done
fi
bash rustval.sh > $W/rustval.log 2>&1
bash rustperf2.sh > $W/rustperf2.log 2>&1
MFS_CLASS=ManifestFsNativeL2Adapter bash objsize.sh > $W/objsize.log 2>&1
MFS_CLASS=ManifestFsNativeL2Adapter bash evict_soak.sh > $W/evict_soak.log 2>&1
for fs in ceph pnfs; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  sudo bash $fs.sh mount >/dev/null 2>&1; c=ceph; [ $fs = pnfs ] && c=lattice
  $LMC_PY scen.py --fs $fs-prA --counters $c --scen probe,1,2,3,5,6,6l,7,7b,ops; echo "PRA_SCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-prA; echo "PRA_MP_${fs}_EXIT=$?"
done > $W/prA.log 2>&1
echo ZC_ALL_DONE
