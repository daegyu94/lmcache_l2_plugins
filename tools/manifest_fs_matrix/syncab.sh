#!/bin/bash
# sync_log on vs off for manifest_fs on the mounted DFS: single-key 16 MiB
# stores (1 and 4 clients) and 32 x 4 MiB batches (4 clients).
cd "$(dirname "$0")"
source env.sh
fs=$1; srv=$2; align=$3
for mode in sync nosync; do
  extra=$([ $mode = nosync ] && echo --mfs-nosync)
  $LMC_PY perf.py --fs $fs-sync-$mode --align $align --kinds manifest_fs --clients 1,4 --reps 3 $extra --srvstats $srv
  $LMC_PY perf.py --fs $fs-sync-$mode-batch --align $align --kinds manifest_fs --clients 4 --num-keys 32 \
      --size-kb 4096 --in-flight 2 --rounds 8 --reps 3 $extra --srvstats $srv
done
echo "SYNCAB_${fs}_DONE"
