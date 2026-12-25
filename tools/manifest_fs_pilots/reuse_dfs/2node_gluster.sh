#!/bin/bash
# manifest_fs on GlusterFS: one brick (XFS image on tmpfs) served by a container on the
# server; two FUSE mounts here (one client daemon each).
# env: SRV_SSH SRV_IP (see 2node_common.sh).  up|run|down|all
FS=gluster; source "$(dirname "$0")/2node_common.sh"
T=/dev/shm/mfs2n_gluster; C=mfs2n-gluster; V=mfsdfs
G() { S "sudo docker exec $C gluster --mode=script $*"; }
up() {
  S "[ ! -e $T ] && ! sudo docker inspect $C >/dev/null 2>&1" || { echo "$T or $C exists: run down first"; return 3; }
  S "mkdir -p $T/brickfs && truncate -s 24G $T/xfs.img && mkfs.xfs -q -f -i size=512 $T/xfs.img &&
     sudo mount -o loop $T/xfs.img $T/brickfs && sudo mkdir $T/brickfs/brick" || return 1
  pull_image || return 1
  S "sudo docker run -d --name $C --network host --privileged -v $T/brickfs:/data ubuntu:24.04 sleep infinity >/dev/null &&
     sudo docker exec $C sh -c 'apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq glusterfs-server >/dev/null' &&
     sudo docker exec $C glusterd && sleep 3 && sudo docker exec $C gluster --version | head -1" || return 1
  G volume create $V $SRV_IP:/data/brick force || return 1
  local o
  for o in performance.strict-o-direct=on network.remote-dio=disable performance.quick-read=off \
    performance.io-cache=off performance.read-ahead=off performance.write-behind=off \
    performance.stat-prefetch=off performance.open-behind=off performance.readdir-ahead=off \
    performance.nl-cache=off performance.md-cache-timeout=0; do
    G volume set $V ${o%%=*} ${o#*=} || return 1
  done
  G volume start $V || return 1
  local m
  for m in $W $R; do sudo mkdir -p $m && sudo mount -t glusterfs $SRV_IP:/$V $m || return 1; done
  mounted
}
down() {
  local m
  for m in $W $R; do mountpoint -q $m && sudo umount $m; sudo rmdir $m 2>/dev/null; done
  S "sudo docker rm -f $C >/dev/null; mountpoint -q $T/brickfs && sudo umount $T/brickfs; mountpoint -q $T/brickfs || sudo rm -rf $T"
  drop_image
}
main "$@"
