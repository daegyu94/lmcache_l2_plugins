#!/bin/bash
# GlusterFS 2 x (2 + 1) arbiter volume: full pass, pilot and mixed fleet.
cd "$(dirname "$0")"
source env.sh
sudo bash ceph.sh umount >/dev/null 2>&1; sudo bash pnfs.sh umount >/dev/null 2>&1; sudo bash nfs.sh umount >/dev/null 2>&1
sudo bash gluster.sh mount >/dev/null 2>&1; echo "GLUSTER_MOUNT_EXIT=$?"
bash run_fs.sh gluster gluster
bash pilot.sh gluster gluster 4096
$LMC_PY mixed.py --fs gluster --srvstats gluster --secs 60 --align 4096; echo "MIXED_EXIT=$?"
echo GLUSTER_ALL_DONE
