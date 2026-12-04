#!/bin/bash
# GlusterFS load-only: fs_native vs manifest_fs, 5 alternating blocks, plus
# manifest_fs with its payload checks skipped (diagnostics: CPU share).
cd "$(dirname "$0")"
source env.sh
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash gluster.sh mount >/dev/null 2>&1; echo "GD_MOUNT=$?"
for b in 0 1 2 3 4; do
  for k in fs_native manifest_fs nocheck; do
    [ $((b % 2)) = 1 ] && k=$(echo "nocheck manifest_fs fs_native" | cut -d" " -f$(( $(echo "fs_native manifest_fs nocheck" | tr " " "\n" | grep -nx $k | cut -d: -f1) )))
    extra=""; kind=$k; [ $k = nocheck ] && { extra=--diag-nocheck; kind=manifest_fs; }
    $LMC_PY ratio.py --fs gluster-gd-$k-b$b --srvstats gluster --align 4096 --kinds $kind --fracs 0 --blocks 1 \
        --no-repeat --secs 20 $extra 2>&1 | grep "^RATIO " | sed "s/^RATIO /GD $k b$b /" | cut -c1-260
  done
done
echo GD_DONE
