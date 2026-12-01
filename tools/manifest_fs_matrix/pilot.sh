#!/bin/bash
# Pilot (one repetition each) of the experiments where manifest_fs should
# differ, on the mounted DFS. usage: pilot.sh <fs> <srvstats nfs|ceph|none> <align>
cd "$(dirname "$0")"
source env.sh
fs=$1; srv=$2; align=$3
for kb in 1024 4096; do
  [ $((kb * 1024 % align)) -eq 0 ] && a=$align || a=4096
  kinds=manifest_fs,nixl_dyn
  [ $((kb * 1024 % align)) -eq 0 ] && kinds=fs_native,$kinds || kinds=fs_native_buf,$kinds
  $LMC_PY perf.py --fs $fs-pilot-$kb --align $a --kinds $kinds --clients 4 --num-keys 32 \
      --size-kb $kb --in-flight 2 --rounds 8 --reps 1 --srvstats $srv; echo "BATCH_${kb}_EXIT=$?"
done
$LMC_PY vis.py --fs $fs-pilot --reps 3 --size-kb $((align / 1024 > 1024 ? align / 1024 : 1024)) --align $align \
    --kinds fs_native,manifest_fs,nixl_dyn; echo "VIS_EXIT=$?"
