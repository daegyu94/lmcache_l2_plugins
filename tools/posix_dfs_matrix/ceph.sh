#!/bin/bash
# Single-node MicroCeph (3 loop OSDs, replica size 1) + CephFS kernel client per netns.
# usage: ceph.sh install <snapdir> | up | mount | umount | mdsops | down
set -u
source "$(dirname "$0")/env.sh"
C=microceph.ceph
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
  for i in 1 2 3 4; do
    m=$LMC_MNT/n$i; mkdir -p $m
    mountpoint -q $m && umount $m
    nsenter --net=/run/netns/lmcn$i mount -t ceph 10.77.0.254:6789:/ $m \
      -o name=admin,secret=$key,mds_namespace=lmcfs,noshare${2:+,$2} || exit 1
  done
  chown $LMC_UID:$LMC_GID $LMC_MNT/n1
  grep " $LMC_MNT/" /proc/mounts
  ;;
umount)
  for i in 1 2 3 4; do umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i 2>/dev/null; done
  ;;
mdsops)
  mds=$($C fs status lmcfs --format json | python3 -c 'import json,sys; print([m["name"] for m in json.load(sys.stdin)["mdsmap"] if m["state"]=="active"][0])')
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
