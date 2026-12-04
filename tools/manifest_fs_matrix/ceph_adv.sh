#!/bin/bash
# CephFS: alignment probe, mixed fleet, NIXL time-to-visible, nixl_store baseline.
cd "$(dirname "$0")"
source env.sh
sudo bash nfs.sh umount >/dev/null 2>&1
sudo bash ceph.sh mount >/dev/null 2>&1; echo "CEPH_MOUNT_EXIT=$?"
# Alignment: a 4092 KiB payload makes a manifest_fs object (4 KiB header +
# payload) exactly one 4 MiB RADOS object; 4096 KiB spans two.
for kb in 4092 4096; do
  $LMC_PY perf.py --fs cephfs-align-$kb --align 4096 --kinds manifest_fs --clients 4 --num-keys 32 \
      --size-kb $kb --in-flight 2 --rounds 8 --reps 2 --srvstats ceph; echo "ALIGN_${kb}_EXIT=$?"
done
$LMC_PY mixed.py --fs cephfs --srvstats ceph --secs 60 --size-kb 4096 --align 4194304; echo "MIXED_EXIT=$?"
$LMC_PY vis.py --fs cephfs-pilot-nixl --reps 3 --kinds nixl_dyn --size-kb 4096 --align 4194304; echo "VIS_NIXL_EXIT=$?"
$LMC_PY perf.py --fs cephfs-nixlpool --align 4194304 --kinds nixl_pool,nixl_dyn,fs_native,manifest_fs --clients 1 \
    --num-keys 32 --size-kb 4096 --in-flight 2 --rounds 8 --reps 2 --srvstats ceph; echo "POOL_EXIT=$?"
