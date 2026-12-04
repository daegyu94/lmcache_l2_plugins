#!/bin/bash
# knfsd export of a loop-backed XFS for the four netns clients.
# usage: nfs.sh up | mount <vers> [extra opts] | umount | down
# Lease and grace are shortened to 30 s / 15 s (set before nfsd starts) to keep
# lease-expiry scenarios short (a cut client's lock goes after the lease).
set -u
source "$(dirname "$0")/env.sh"
IMG=$LMC_IMG_DIR/nfs.img
SRV=$LMC_SRV/nfs
# nfs-server state before the first `up`, restored by `down`.
PRIOR=/run/lmcmatrix-nfs-server.prior
# knfsd lease and grace before `up` changed them, restored by `down`.
PRIOR_TIMES=/run/lmcmatrix-nfsd-times.prior
case "$1" in
up)
  mkdir -p $(dirname $IMG) $SRV
  if ! mountpoint -q $SRV; then
    [ -f $IMG ] || { truncate -s 4G $IMG; mkfs.xfs -q $IMG; }
    mount -o loop $IMG $SRV
  fi
  chown $LMC_UID:$LMC_GID $SRV
  [ -f $PRIOR ] || echo "$(systemctl is-active nfs-server) $(systemctl is-enabled nfs-server 2>/dev/null)" > $PRIOR
  if ! systemctl is-active -q nfs-server; then
    [ -f $PRIOR_TIMES ] || echo "$(cat /proc/fs/nfsd/nfsv4leasetime) $(cat /proc/fs/nfsd/nfsv4gracetime)" > $PRIOR_TIMES
    echo 30 > /proc/fs/nfsd/nfsv4leasetime
    echo 15 > /proc/fs/nfsd/nfsv4gracetime
    systemctl start nfs-server
  fi
  exportfs -o rw,sync,no_root_squash,no_subtree_check,fsid=7701 10.77.0.0/24:$SRV
  exportfs -v | grep lmcmatrix
  # The lease can only be set before nfsd starts; an already running server keeps its own.
  [ "$(cat /proc/fs/nfsd/nfsv4leasetime)" = 30 ] || echo "WARNING: knfsd lease is not 30 s; pass --lease to scen.py" >&2
  cat /proc/fs/nfsd/nfsv4leasetime /proc/fs/nfsd/nfsv4gracetime /proc/fs/nfsd/versions
  ;;
mount)
  v=$2; extra=${3:-}
  opts=vers=$v,proto=tcp,hard,rsize=1048576,wsize=1048576${extra:+,$extra}
  for i in 1 2 3 4; do
    m=$LMC_MNT/n$i
    on_node $i "mkdir -p $m; mountpoint -q $m && umount $m; nsenter --net=/run/netns/lmcn$i mount -t nfs -o $opts $LMC_SERVER_IP:$SRV $m" || exit 1
  done
  view_mounts $LMC_SERVER_IP:$SRV nfs $opts || exit 1
  grep " $LMC_MNT/" /proc/mounts
  ;;
umount)
  for i in 1 2 3 4; do
    on_node $i "for k in 1 2 3 4 5; do grep -q \" $LMC_MNT/n$i \" /proc/mounts || break; umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i; done"
    umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i 2>/dev/null
  done
  ;;
down)
  bash "$0" umount
  exportfs -u 10.77.0.0/24:$SRV 2>/dev/null
  if [ -f $PRIOR ]; then
    read -r act en < $PRIOR
    [ "$act" = active ] || systemctl stop nfs-server
    [ "$en" = enabled ] || systemctl disable nfs-server 2>/dev/null
    rm -f $PRIOR
    if [ -f $PRIOR_TIMES ]; then
      read -r lease grace < $PRIOR_TIMES
      # Writable only while nfsd is stopped; a running server keeps 30 s / 15 s.
      if ! systemctl is-active -q nfs-server && echo $lease > /proc/fs/nfsd/nfsv4leasetime && echo $grace > /proc/fs/nfsd/nfsv4gracetime; then
        rm -f $PRIOR_TIMES
      else
        echo "nfs.sh: knfsd lease/grace stay 30 s / 15 s until nfsd is stopped and they are reset (prior: $lease / $grace)" >&2
      fi
    fi
  else
    echo "nfs.sh: no state from 'up'; nfs-server left as it is" >&2
  fi
  umount $SRV 2>/dev/null
  rm -f $IMG
  ;;
esac
