#!/bin/bash
# After run2x2.sh: redo the Rust scenarios that failed on ENOSPC (CephFS, GlusterFS).
cd "$(dirname "$0")"; source env.sh
W=$WORK
until grep -aq RUN2X2_DONE $W/run2x2.log; do sleep 30; done
for fs in ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  sudo bash $fs.sh mount >/dev/null 2>&1; c=$fs
  LMC_AGENT=rust_agent.py $LMC_PY scen.py --fs $fs-rust2 --counters $c --scen probe,1,2,3,5,6,7,7b; echo "RVSCEN2_${fs}_EXIT=$?"
done
echo RESCEN_DONE
