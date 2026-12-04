#!/bin/bash
# Full multi-node pass on the mounted DFS: scenarios, MP servers, throughput,
# cross-node lookups and loads. usage: run_fs.sh <fs name> <counters> [scenarios]
set -u
cd "$(dirname "$0")"
source env.sh
fs=$1; counters=$2; scen=${3:-probe,1,2,3,5,6,6l,7,7b,ops}
# L1 alignment for perf.py: the largest st_blksize of the mount (fs_native's O_DIRECT check).
align=${LMC_ALIGN:-1048576}
[ "$scen" = none ] || { $LMC_PY scen.py --fs $fs --counters $counters --scen $scen; echo "SCEN_EXIT=$?"; }
# Partition scenarios get a CephFS client evicted and blocklisted (its mount
# then fails with EACCES): remount every client before the next stage.
[ "$counters" = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
$LMC_PY mp.py --fs $fs; echo "MP_EXIT=$?"
$LMC_PY perf.py --fs $fs --align $align; echo "PERF_EXIT=$?"
$LMC_PY perf.py --fs $fs --align $align --mode cross; echo "CROSS_EXIT=$?"
