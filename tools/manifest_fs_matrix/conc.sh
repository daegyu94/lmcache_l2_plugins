#!/bin/bash
# Concurrency sweep: closed-loop workers per instance (each one batch of 32 x
# 4 MiB in flight) on a 20-core GB10, at a 50 % store mix; all adapters, two
# blocks. W=2 is the main sweep's setting. usage: conc.sh <pnfs|ceph|gluster>
cd "$(dirname "$0")"
source env.sh
fs=$1
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
case $fs in
  pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice; align=1048576 ;;
  ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph; align=4194304 ;;
  gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster; align=4096 ;;
esac
echo "CONC_${fs}_MOUNT=$?"
for w in 1 4 8 16; do
  $LMC_PY ratio.py --fs $fs-conc-w$w --srvstats $srv --align $align --workers $w \
      --fracs 0.5 --blocks 2 --no-repeat
done
echo "CONC_${fs}_DONE"
