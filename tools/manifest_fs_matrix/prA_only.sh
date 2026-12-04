#!/bin/bash
# PR A validation (Python adapter), independent of the Rust build.
cd "$(dirname "$0")"; source env.sh
for fs in ceph pnfs; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  sudo bash $fs.sh mount >/dev/null 2>&1; c=ceph; [ $fs = pnfs ] && c=lattice
  $LMC_PY scen.py --fs $fs-prA --counters $c --scen probe,1,2,3,5,6,6l,7,7b,ops; echo "PRA_SCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-prA; echo "PRA_MP_${fs}_EXIT=$?"
done
echo PRA_ALL_DONE
