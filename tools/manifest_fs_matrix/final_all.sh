#!/bin/bash
# Final pass with the current code on NFS 4.2, CephFS and GlusterFS: scenarios,
# MP servers, throughput, cross-node, pilot (batches, server ops, visibility)
# and the mixed fleet. Earlier logs are kept in logs-<date>.
cd "$(dirname "$0")"
source env.sh
[ -d "$LMC_LOGS" ] && mv "$LMC_LOGS" "$LMC_LOGS-$(date +%Y%m%d-%H%M)"
um() { for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done; }
um; sudo bash nfs.sh mount 4.2 >/dev/null; echo "FINAL_NFS_MOUNT=$?"
bash run_fs.sh nfs42 nfs; bash pilot.sh nfs42 nfs 1048576
$LMC_PY mixed.py --fs nfs42 --srvstats nfs --secs 60; echo "FINAL_NFS_DONE"
um; sudo bash ceph.sh mount >/dev/null 2>&1; echo "FINAL_CEPH_MOUNT=$?"
LMC_ALIGN=4194304 bash run_fs.sh cephfs ceph; sudo bash ceph.sh mount >/dev/null 2>&1
bash pilot.sh cephfs ceph 4194304
$LMC_PY mixed.py --fs cephfs --srvstats ceph --secs 60 --size-kb 4096 --align 4194304; echo "FINAL_CEPH_DONE"
um; sudo bash gluster.sh mount >/dev/null 2>&1; echo "FINAL_GLUSTER_MOUNT=$?"
bash run_fs.sh gluster gluster; bash pilot.sh gluster gluster 4096
$LMC_PY mixed.py --fs gluster --srvstats gluster --secs 60 --align 4096; echo "FINAL_GLUSTER_DONE"
um
