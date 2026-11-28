#!/bin/bash
# knfsd export of a loop-backed XFS for the four netns clients.
# usage: nfs.sh up | mount <vers> [extra opts] | umount | down
# Lease and grace are shortened to 30 s / 15 s (set before nfsd starts) to keep
# lease-expiry scenarios short; the plugin runs with lease_s=30 to match.
set -u
source "$(dirname "$0")/env.sh"
IMG=$LMC_IMG_DIR/nfs.img
SRV=$LMC_SRV/nfs
case "$1" in
up)
  mkdir -p $(dirname $IMG) $SRV
  if ! mountpoint -q $SRV; then
    [ -f $IMG ] || { truncate -s 4G $IMG; mkfs.xfs -q $IMG; }
    mount -o loop $IMG $SRV
  fi
  chown $LMC_UID:$LMC_GID $SRV
  if ! systemctl is-active -q nfs-server; then
    echo 30 > /proc/fs/nfsd/nfsv4leasetime
    echo 15 > /proc/fs/nfsd/nfsv4gracetime
    systemctl start nfs-server
  fi
  exportfs -o rw,sync,no_root_squash,no_subtree_check,fsid=7701 10.77.0.0/24:$SRV
  exportfs -v | grep lmcmatrix
  cat /proc/fs/nfsd/nfsv4leasetime /proc/fs/nfsd/nfsv4gracetime /proc/fs/nfsd/versions
  ;;
mount)
  v=$2; extra=${3:-}
  for i in 1 2 3 4; do
    m=$LMC_MNT/n$i; mkdir -p $m
    mountpoint -q $m && umount $m
    nsenter --net=/run/netns/lmcn$i mount -t nfs -o vers=$v,proto=tcp,hard,rsize=1048576,wsize=1048576${extra:+,$extra} 10.77.0.254:$SRV $m || exit 1
  done
  grep lmcdfs /proc/mounts
  ;;
umount)
  for i in 1 2 3 4; do umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i 2>/dev/null; done
  ;;
down)
  bash "$0" umount
  exportfs -u 10.77.0.0/24:$SRV 2>/dev/null
  systemctl stop nfs-server
  systemctl disable nfs-server 2>/dev/null
  umount $SRV 2>/dev/null
  rm -f $IMG
  ;;
esac
