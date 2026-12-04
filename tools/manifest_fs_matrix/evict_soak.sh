#!/bin/bash
# 1) Serving replay, one shared namespace, normal capacity: pNFS, CephFS, GlusterFS.
# 2) The replay under capacity pressure (1 GiB L2 per server): manifest_fs's own
#    segment FIFO vs LMCache's LRU controller for fs_native and nixl_dyn (CephFS, pNFS).
# 3) Soak: 45 min of 50 % stores at 16 GiB per instance (CephFS).
cd "$(dirname "$0")"
source env.sh
mnt() {
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $1 in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1 ;;
  esac
}
for fs in pnfs ceph gluster; do
  mnt $fs; $LMC_PY replay.py --fs $fs-replay2 2>&1 | grep -E "^REPLAY" | cut -c1-300; echo "ES_REPLAY_${fs}_DONE"
done
for fs in ceph pnfs; do
  mnt $fs; $LMC_PY replay.py --fs $fs-evict --cap-gb 1 --lru --secs 120 2>&1 | grep -E "^REPLAY" | cut -c1-300; echo "ES_EVICT_${fs}_DONE"
done
mnt ceph; $LMC_PY soak.py --fs ceph-soak --minutes 45 --cap-gb 16 2>&1 | grep -E "^SOAK|Traceback" | cut -c1-300; echo "ES_SOAK_DONE"
echo ES_ALL_DONE
