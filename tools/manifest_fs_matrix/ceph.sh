#!/bin/bash
# Single-node MicroCeph (3 loop OSDs, replica size 1) + CephFS kernel client per netns.
# usage: ceph.sh install <snapdir> | up | mount | umount | mdsops | down
set -u
source "$(dirname "$0")/env.sh"
# Multi-node: LMC_CEPH_CMD runs the ceph CLI of an existing cluster (e.g. through
# ssh), LMC_CEPH_MON is its monitor address and LMC_CEPH_FS the file system.
C=${LMC_CEPH_CMD:-microceph.ceph}
FS=${LMC_CEPH_FS:-lmcfs}
MON=${LMC_CEPH_MON:-10.77.0.254:6789}
case "$1" in
install)
  d=$2
  for s in core22 core24 microceph; do
    f=$(ls $d/${s}_*.snap 2>/dev/null | head -1); [ -n "$f" ] || continue
    snap ack ${f%.snap}.assert && snap install $f
  done
  ;;
up)
  microceph cluster bootstrap --microceph-ip 10.77.0.254 --mon-ip 10.77.0.254 \
    --public-network 10.77.0.0/24 --cluster-network 10.77.0.0/24 || true
  $C config set global mon_allow_pool_size_one true
  $C config set global osd_pool_default_size 1
  $C config set global osd_pool_default_min_size 1
  microceph disk add loop,4G,3
  $C fs volume create lmcfs || true
  for p in $($C osd pool ls); do $C osd pool set $p size 1 --yes-i-really-mean-it; done
  for k in $(seq 60); do $C fs status lmcfs | grep -q active && break; sleep 2; done
  $C -s
  ;;
mount)
  key=$($C auth get-key client.admin)
  opts=name=admin,secret=$key,mds_namespace=$FS,noshare${2:+,$2}
  for i in 1 2 3 4; do
    m=$LMC_MNT/n$i
    on_node $i "mkdir -p $m; mountpoint -q $m && umount $m; nsenter --net=/run/netns/lmcn$i mount -t ceph $MON:/ $m -o $opts" || exit 1
  done
  chown $LMC_UID:$LMC_GID $LMC_MNT/n1
  view_mounts $MON:/ ceph $opts || exit 1
  grep " $LMC_MNT/" /proc/mounts
  ;;
umount)
  for i in 1 2 3 4; do
    on_node $i "for k in 1 2 3 4 5; do grep -q \" $LMC_MNT/n$i \" /proc/mounts || break; umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i; done"
    umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i 2>/dev/null
  done
  ;;
mdsops)
  mds=$($C fs status $FS --format json | python3 -c 'import json,sys; print([m["name"] for m in json.load(sys.stdin)["mdsmap"] if m["state"]=="active"][0])')
  $C tell mds.$mds perf dump 2>/dev/null | python3 -c '
import json,sys
d=json.load(sys.stdin)["mds_server"]
print(json.dumps({k[4:-8].upper(): v["avgcount"] for k,v in d.items() if k.startswith("req_") and k.endswith("_latency")}))'
  ;;
down)
  bash "$0" umount
  snap remove --purge microceph
  for s in core22 core24; do snap list $s >/dev/null 2>&1 && snap remove --purge $s; done
  ;;
esac
