#!/bin/bash
# CephFS object size vs the 4 KiB per-object header: does a larger RADOS
# object size remove the load penalty of objects that span two objects?
cd "$(dirname "$0")"
source env.sh
sudo bash pnfs.sh umount >/dev/null 2>&1; sudo bash nfs.sh umount >/dev/null 2>&1
sudo bash ceph.sh mount >/dev/null 2>&1; echo "CEPH_MOUNT_EXIT=$?"
for c in 1 4; do
  for os_ in 0 16777216 67108864; do
    $LMC_PY perf.py --fs cephfs-layout-c$c-os$os_ --align 4194304 --kinds manifest_fs --clients $c --num-keys 32 \
        --size-kb 4096 --in-flight 2 --rounds 8 --reps 2 --mfs-io 32 --ceph-object-size $os_ --srvstats ceph
    echo "LAYOUT_c${c}_os${os_}_EXIT=$?"
  done
  $LMC_PY perf.py --fs cephfs-layout-c$c-fsn --align 4194304 --kinds fs_native --clients $c --num-keys 32 \
      --size-kb 4096 --in-flight 2 --rounds 8 --reps 2 --srvstats ceph; echo "LAYOUT_c${c}_fsn_EXIT=$?"
done
