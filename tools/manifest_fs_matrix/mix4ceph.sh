#!/bin/bash
# CephFS in-server mix without 2 MiB: CephFS reports a 4 MiB block size, so
# NIXL refuses 2 MiB buffers at 4 MiB alignment and fs_native reads them
# buffered (page cache). 4 / 8 / 16 / 32 MiB, one worker each, otherwise as
# mix5.sh.
cd "$(dirname "$0")"
source env.sh
trap 'echo M4_ALL_DONE' EXIT
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash ceph.sh mount >/dev/null 2>&1; echo "M4_ceph_MOUNT=$?"
$LMC_PY ratio.py --fs ceph-mix4 --srvstats ceph --align 4194304 --kinds fs_native,nixl_dyn,manifest_fs \
    --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 --size-kb 4096 --keys 32 --workers 4 \
    --mix-kb 4096,8192,16384,32768 2>&1 | grep "^RATIO " | sed "s/^RATIO /M4 ceph /" | cut -c1-260
