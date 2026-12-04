#!/bin/bash
# CephFS striping vs the 4 KiB per-object header: with stripe_count > 1 a
# 4 MiB read spans several RADOS objects for every adapter, so the header's
# extra boundary costs one small request instead of a second object.
cd "$(dirname "$0")"
source env.sh
sudo bash gluster.sh umount >/dev/null 2>&1; sudo bash pnfs.sh umount >/dev/null 2>&1; sudo bash nfs.sh umount >/dev/null 2>&1
sudo bash ceph.sh mount >/dev/null 2>&1; echo "CEPH_MOUNT_EXIT=$?"
for c in 1 4; do
  for su_sc in 1048576:4 2097152:2; do
    su=${su_sc%:*}; sc=${su_sc#*:}
    for kind in manifest_fs fs_native; do
      $LMC_PY perf.py --fs cephfs-stripe-c$c-$su-$sc-$kind --align 4194304 --kinds $kind --clients $c --num-keys 32 \
          --size-kb 4096 --in-flight 2 --rounds 8 --reps 2 --mfs-io 32 \
          --ceph-stripe-unit $su --ceph-stripe-count $sc --ceph-object-size 4194304 --srvstats ceph
      echo "STRIPE_c${c}_${su}x${sc}_${kind}_EXIT=$?"
    done
  done
done
echo CEPH_STRIPE_DONE
