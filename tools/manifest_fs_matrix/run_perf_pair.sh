#!/bin/bash
# CephFS perf (MP already passed), then NFS: full pass again with the isal and peer-slot fixes.
cd "$(dirname "$0")"
source env.sh
L=$LMC_LOGS
rm -rf $L/cephfs/perf $L/cephfs-try $L/nfs42
$LMC_PY perf.py --fs cephfs --align 4194304; echo "CEPH_PERF_EXIT=$?"
$LMC_PY perf.py --fs cephfs --align 4194304 --mode cross; echo "CEPH_CROSS_EXIT=$?"
sudo bash ceph.sh umount
sudo bash nfs.sh mount 4.2 >/dev/null; echo "NFS_MOUNT_EXIT=$?"
bash run_fs.sh nfs42 nfs; echo "NFS_ALL_EXIT=$?"
