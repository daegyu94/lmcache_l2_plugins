#!/bin/bash
# CephFS without replication: the data pool cephfs_data at size 1 (metadata
# pool unchanged, size 2). 2 / 8 / 16 MiB, fs_native, nixl_store_dynamic,
# manifest_fs, 0/50/100 % stores, two blocks. Then back to the recorded
# defaults (size 2, min_size 1, mon_allow_pool_size_one false), waiting for
# the backfill to finish.
cd "$(dirname "$0")"
source env.sh
trap 'echo CR1_ALL_DONE' EXIT
C="ssh -T -o BatchMode=yes server1 sudo ceph"
clean() {  # wait until every PG is active+clean (up to 30 min)
  for _ in $(seq 360); do
    s=$($C pg stat 2>/dev/null)
    echo "$s" | grep -q "active+clean;" && ! echo "$s" | grep -qE "degraded|backfill|recover|undersized|peering" && return 0
    sleep 5
  done
  return 1
}
restore() {
  $C osd pool set cephfs_data size 2 && $C osd pool set cephfs_data min_size 1 \
      && $C config set mon mon_allow_pool_size_one false \
      && $C tell 'mon.*' config set mon_allow_pool_size_one false >/dev/null && echo CR1_SETTINGS_RESTORED
  clean && echo CR1_CLEAN_AFTER_RESTORE || echo CR1_NOT_CLEAN_AFTER_30MIN
  echo "CR1_FINAL size=$($C osd pool get cephfs_data size) min=$($C osd pool get cephfs_data min_size) allow_mon=$($C config get mon mon_allow_pool_size_one) running=$($C tell mon.server1 config get mon_allow_pool_size_one | tr -d " \n") $($C health)"
}
# Leftover of scenario 5b (see pnfsmirror.sh): removed before the pool
# changes, so going back to size 2 copies no more than it must.
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash ceph.sh mount >/dev/null 2>&1 && sudo rm -rf $LMC_MNT/n1/ceph-pra_s5b_enospc_* && echo CR1_LEFTOVER_REMOVED
sudo bash ceph.sh umount >/dev/null 2>&1
echo "CR1_BEFORE $($C osd pool get cephfs_data size) $($C osd pool get cephfs_data min_size) allow=$($C config get mon mon_allow_pool_size_one) $($C health)"
# The running mons apply this setting only through "tell": set both, check all three.
$C config set mon mon_allow_pool_size_one true && $C tell 'mon.*' config set mon_allow_pool_size_one true >/dev/null
for m in server1 server2 server3; do
  $C tell mon.$m config get mon_allow_pool_size_one | grep -q true || { echo "CR1_NOT_APPLIED $m"; restore; exit 1; }
done
$C osd pool set cephfs_data size 1 --yes-i-really-mean-it || { echo CR1_SET_FAILED; restore; exit 1; }
clean && echo "CR1_SIZE1 $($C osd pool get cephfs_data size) $($C osd pool get cephfs_data min_size)" \
    || { echo CR1_NOT_CLEAN; restore; exit 1; }
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash ceph.sh mount >/dev/null 2>&1; echo "CR1_MOUNT=$?"
for kb in 2048 8192 16384; do
  $LMC_PY ratio.py --fs ceph-r1-$((kb / 1024))m --srvstats ceph --align 4194304 \
      --kinds fs_native,nixl_dyn,manifest_fs --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 \
      --size-kb $kb --keys $((131072 / kb)) 2>&1 | grep "^RATIO " | sed "s/^RATIO /CR1 $((kb / 1024))m /" | cut -c1-260
done
sudo bash ceph.sh umount >/dev/null 2>&1
restore
