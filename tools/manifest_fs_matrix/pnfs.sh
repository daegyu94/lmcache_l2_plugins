#!/bin/bash
# pNFS via knfsd: a second export (ext4 on a loop image) with the "pnfs" option.
# ext4 has no block mapping export op, so knfsd offers only the flexfiles layout,
# whose data server is knfsd itself: netns clients can use it without blkmapd.
# usage: pnfs.sh up | mount | umount | down   (needs nfs.sh up first: nfsd running)
set -u
source "$(dirname "$0")/env.sh"
IMG=$LMC_IMG_DIR/pnfs.img
SRV=$LMC_SRV/pnfs
case "$1" in
up)
  mkdir -p $(dirname $IMG) $SRV
  if ! mountpoint -q $SRV; then
    [ -f $IMG ] || { truncate -s 2G $IMG; mkfs.ext4 -q -F $IMG; }
    mount -o loop $IMG $SRV
  fi
  chown $LMC_UID:$LMC_GID $SRV
  exportfs -o rw,sync,no_root_squash,no_subtree_check,pnfs,fsid=7702 10.77.0.0/24:$SRV
  exportfs -v | grep pnfs
  ;;
mount)
  # Multi-node: LMC_PNFS_MDS names an external flex-files MDS (e.g. Lattice),
  # mounted at its root; otherwise the knfsd export above.
  if [ -n "${LMC_PNFS_MDS:-}" ]; then src=$LMC_PNFS_MDS:/; v=4.2; else src=$LMC_SERVER_IP:$SRV; v=4.1; fi
  for i in 1 2 3 4; do
    m=$LMC_MNT/n$i
    on_node $i "mkdir -p $m; mountpoint -q $m && umount $m; nsenter --net=/run/netns/lmcn$i mount -t nfs -o vers=$v,proto=tcp,hard $src $m" || exit 1
  done
  [ -n "${LMC_PNFS_MDS:-}" ] && chown $LMC_UID:$LMC_GID $LMC_MNT/n1
  view_mounts $src nfs vers=$v || exit 1
  grep " $LMC_MNT/" /proc/mounts
  ;;
umount)
  for i in 1 2 3 4; do
    on_node $i "for k in 1 2 3 4 5; do grep -q \" $LMC_MNT/n$i \" /proc/mounts || break; umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i; done"
    umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i 2>/dev/null
  done ;;
down)
  bash "$0" umount
  exportfs -u 10.77.0.0/24:$SRV 2>/dev/null
  umount $SRV 2>/dev/null
  rm -f $IMG
  ;;
esac
