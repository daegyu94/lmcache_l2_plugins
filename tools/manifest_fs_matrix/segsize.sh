#!/bin/bash
# manifest_fs under continuous eviction at both ends of its automatic segment
# size: capacity 8 GiB (64 MiB segments) and 128 GiB (1 GiB segments), each
# written about twice over; 80 % stores, 20 % loads of the preloaded batches
# (which the oldest-first drops turn into misses). usage: segsize.sh <pnfs|ceph|gluster>
cd "$(dirname "$0")"
source env.sh
fs=$1
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
case $fs in
  pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; srv=lattice; align=1048576 ;;
  ceph) sudo bash ceph.sh mount >/dev/null 2>&1; srv=ceph; align=4194304 ;;
  gluster) sudo bash gluster.sh mount >/dev/null 2>&1; srv=gluster; align=4096 ;;
esac
echo "SEG_${fs}_MOUNT=$?"
# Drop storm: 1 GiB capacity, a segment dropped every few seconds under readers.
$LMC_PY ratio.py --fs $fs-dropstorm --srvstats $srv --align $align --kinds manifest_fs --fracs 0.8 --blocks 1 --no-repeat --cap-gb 1 --preload 2 --secs 40
$LMC_PY ratio.py --fs $fs-seg64m --srvstats $srv --align $align --kinds manifest_fs --fracs 0.8 --blocks 1 --no-repeat --cap-gb 8 --secs 40
$LMC_PY ratio.py --fs $fs-seg1g --srvstats $srv --align $align --kinds manifest_fs --fracs 0.8 --blocks 1 --no-repeat --cap-gb 128 --secs 400
# Out of space (CephFS quota, 12 GiB on the namespace): the first 40 s cell
# runs into EDQUOT; the quota lifts at 75 s, so the second cell must store again.
[ $fs = ceph ] && $LMC_PY ratio.py --fs $fs-quota --srvstats $srv --align $align --kinds manifest_fs \
    --fracs 0.8,0.8 --blocks 1 --no-repeat --quota-gb 12 --quota-lift-s 75 --secs 40
echo "SEG_${fs}_DONE"
