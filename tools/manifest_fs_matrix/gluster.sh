#!/bin/bash
# Single-brick GlusterFS volume "lmc" on a loop-backed XFS, FUSE client per netns.
# Volume options follow the plugin README (strict O_DIRECT, caching xlators off).
# usage: gluster.sh up | mount [fuse opts] | umount | down
set -u
source "$(dirname "$0")/env.sh"
IMG=$LMC_IMG_DIR/gluster.img
SRV=$LMC_SRV/gluster
case "$1" in
up)
  mkdir -p $(dirname $IMG) $SRV
  if ! mountpoint -q $SRV; then
    [ -f $IMG ] || { truncate -s 4G $IMG; mkfs.xfs -q -i size=512 $IMG; }
    mount -o loop $IMG $SRV
  fi
  mkdir -p $SRV/brick
  systemctl start glusterd
  sleep 2
  if ! gluster volume info lmc >/dev/null 2>&1; then
    gluster --mode=script volume create lmc transport tcp 10.77.0.254:$SRV/brick force
  fi
  for o in performance.strict-o-direct=on network.remote-dio=disable \
           performance.quick-read=off performance.io-cache=off performance.read-ahead=off \
           performance.write-behind=off performance.stat-prefetch=off performance.open-behind=off \
           performance.readdir-ahead=off performance.nl-cache=off performance.md-cache-timeout=0 \
           network.ping-timeout=20; do
    gluster --mode=script volume set lmc ${o%%=*} ${o#*=}
  done
  gluster --mode=script volume start lmc 2>/dev/null || true
  gluster volume info lmc
  gluster --mode=script volume profile lmc start 2>/dev/null || true
  chown $LMC_UID:$LMC_GID $SRV/brick
  ;;
mount)
  extra=${2:-}
  for i in 1 2 3 4; do
    m=$LMC_MNT/n$i
    on_node $i "mkdir -p $m; mountpoint -q $m && umount $m; nsenter --net=/run/netns/lmcn$i mount -t glusterfs ${extra:+-o $extra} $LMC_SERVER_IP:/${LMC_GLUSTER_VOL:-lmc} $m" || exit 1
  done
  chown $LMC_UID:$LMC_GID $LMC_MNT/n1
  view_mounts $LMC_SERVER_IP:/${LMC_GLUSTER_VOL:-lmc} glusterfs $extra || exit 1
  grep " $LMC_MNT/" /proc/mounts
  ;;
umount)
  for i in 1 2 3 4; do
    on_node $i "for k in 1 2 3 4 5; do grep -q \" $LMC_MNT/n$i \" /proc/mounts || break; umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i; done"
    umount $LMC_MNT/n$i 2>/dev/null || umount -l $LMC_MNT/n$i 2>/dev/null
  done
  ;;
down)
  bash "$0" umount
  gluster --mode=script volume stop lmc force 2>/dev/null
  gluster --mode=script volume delete lmc 2>/dev/null
  systemctl stop glusterd
  systemctl disable glusterd 2>/dev/null
  pkill -x glusterfsd; pkill -x glusterfs
  umount $SRV 2>/dev/null
  rm -f $IMG
  ;;
esac
