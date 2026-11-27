#!/bin/bash
# Mount the knfsd export with each option set and try to open an owner pool.
# usage: sudo refusals.sh <export path> <out>
source "$(dirname "$0")/env.sh"
SRV=$1; OUT=$2; M=/mnt/lmcref
mkdir -p $M; : > $OUT
for o in vers=3 vers=3,nolock vers=4.0 vers=4.1 vers=4.2 vers=4.2,nolock vers=4.2,local_lock=flock vers=4.2,local_lock=posix vers=4.2,local_lock=all; do
  umount $M 2>/dev/null
  if ! mount -t nfs -o $o,proto=tcp 10.77.0.254:$SRV $M 2>>$OUT.err; then
    echo "{\"opts\": \"$o\", \"mount\": \"failed\"}" >> $OUT; continue
  fi
  mi=$(grep " $M " /proc/self/mountinfo | head -1)
  res=$(setpriv --reuid=$LMC_UID --regid=$LMC_GID --init-groups env CUDA_VISIBLE_DEVICES= PYTHONPATH=$LMC_PYTHONPATH \
    $LMC_PY -c "
import json, os
from lmcache_l2_plugins.posix_dfs.pool import OwnerPool
r = '$M/ref_' + '$o'.replace(',', '_').replace('=', '')
try:
    p = OwnerPool(r, 'x', capacity_bytes=16 << 20, slab_bytes=16 << 20, nfiles=1, align_bytes=4096, grace_s=1, lease_s=30, heartbeat=False)
    print(json.dumps({'open': 'ok'})); p.close()
except Exception as e:
    print(json.dumps({'open': type(e).__name__, 'msg': str(e)}))
" 2>/dev/null | tail -1)
  echo "{\"opts\": \"$o\", \"mountinfo\": \"$(echo $mi | cut -d' ' -f9-)\", \"result\": $res}" >> $OUT
done
umount $M 2>/dev/null; rmdir $M
