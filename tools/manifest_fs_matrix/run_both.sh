#!/bin/bash
# Full pass on NFS 4.2 then CephFS (current code). Mount switching included.
cd "$(dirname "$0")"
source env.sh
L=$LMC_LOGS
rm -rf $L/nfs42 $L/cephfs $L/nfs-batch $L/cephfs-try
sudo bash ceph.sh umount >/dev/null 2>&1
sudo bash nfs.sh mount 4.2 >/dev/null; echo "NFS_MOUNT_EXIT=$?"
bash run_fs.sh nfs42 nfs; echo "NFS_ALL_EXIT=$?"
$LMC_PY perf.py --fs nfs42 --kinds fs_native,manifest_fs --clients 1 --num-keys 32 --size-kb 1024 --in-flight 4 --rounds 16 > $L/nfs42/batch.txt 2>&1; echo "NFS_BATCH_EXIT=$?"
sudo bash nfs.sh umount
sudo bash ceph.sh mount >/dev/null 2>&1; echo "CEPH_MOUNT_EXIT=$?"
LMC_ALIGN=4194304 bash run_fs.sh cephfs ceph; echo "CEPH_ALL_EXIT=$?"
$LMC_PY perf.py --fs cephfs --align 4194304 --kinds fs_native,manifest_fs --clients 1 --num-keys 8 --size-kb 4096 --in-flight 4 --rounds 16 > $L/cephfs/batch.txt 2>&1; echo "CEPH_BATCH_EXIT=$?"
