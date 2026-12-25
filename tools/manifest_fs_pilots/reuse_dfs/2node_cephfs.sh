#!/bin/bash
# manifest_fs on CephFS: a new single-node cluster (mon, mgr, mds, 2 OSDs, size 1, data on
# tmpfs) in a container on the server; two kernel mounts here with `noshare`.
# env: SRV_SSH SRV_IP (see 2node_common.sh).  up|run|down|all
FS=cephfs; source "$(dirname "$0")/2node_common.sh"
T=/dev/shm/mfs2n_cephfs; C=mfs2n-cephfs
cluster() {  # runs inside the container; $1 = the mon address
  cat <<'IN'
set -e; IP=$1
apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ceph-mon ceph-mgr ceph-osd ceph-mds ceph-common >/dev/null
fsid=$(cat /proc/sys/kernel/random/uuid)
cat > /etc/ceph/ceph.conf <<CONF
[global]
fsid = $fsid
mon_host = [v2:$IP:3300,v1:$IP:6789]
mon_initial_members = a
public_network = $IP/32
auth_allow_insecure_global_id_reclaim = false
mon_allow_pool_size_one = true
osd_pool_default_size = 1
osd_pool_default_min_size = 1
osd_pool_default_pg_autoscale_mode = off
osd_crush_chooseleaf_type = 0
[osd]
# the two sparse block files share the server's /dev/shm (60 GiB here): keep their sum below it
bluestore_block_size = 25769803776
bluestore_block_create = true
CONF
ceph-authtool --create-keyring /tmp/mon.kr --gen-key -n mon. --cap mon 'allow *'
ceph-authtool --create-keyring /etc/ceph/ceph.client.admin.keyring --gen-key -n client.admin --cap mon 'allow *' --cap osd 'allow *' --cap mds 'allow *' --cap mgr 'allow *'
ceph-authtool /tmp/mon.kr --import-keyring /etc/ceph/ceph.client.admin.keyring
monmaptool --create --addv a "[v2:$IP:3300,v1:$IP:6789]" --fsid $fsid /tmp/monmap
mkdir -p /var/lib/ceph/mon/ceph-a /var/lib/ceph/mgr/ceph-a /var/lib/ceph/mds/ceph-a
ceph-mon --mkfs -i a --monmap /tmp/monmap --keyring /tmp/mon.kr
ceph-mon -i a
ceph auth get-or-create mgr.a mon 'allow profile mgr' osd 'allow *' mds 'allow *' -o /var/lib/ceph/mgr/ceph-a/keyring
ceph-mgr -i a
for n in 0 1; do
  uuid=$(cat /proc/sys/kernel/random/uuid); id=$(ceph osd new $uuid); d=/var/lib/ceph/osd/ceph-$id
  mkdir -p $d
  ceph auth get-or-create osd.$id mon 'allow profile osd' mgr 'allow profile osd' osd 'allow *' -o $d/keyring
  ceph-osd -i $id --mkfs --osd-uuid $uuid
  ceph-osd -i $id
done
ceph auth get-or-create mds.a mon 'allow profile mds' osd 'allow rwx' mds 'allow' mgr 'allow profile mds' -o /var/lib/ceph/mds/ceph-a/keyring
ceph osd pool create meta 32; ceph osd pool create data 128
ceph fs new lmcfs meta data
ceph-mds -i a
ceph osd set noscrub; ceph osd set nodeep-scrub
IN
}
CE() { S "sudo docker exec $C ceph $*"; }
up() {
  S "[ ! -e $T ] && ! sudo docker inspect $C >/dev/null 2>&1" || { echo "$T or $C exists: run down first"; return 3; }
  pull_image || return 1
  S "mkdir -p $T && sudo docker run -d --name $C --network host --privileged -v $T:/var/lib/ceph ubuntu:24.04 sleep infinity >/dev/null" || return 1
  cluster | S "sudo docker exec -i $C bash -s $SRV_IP" || return 1
  local k ok=
  for k in $(seq 90); do
    CE fs status lmcfs 2>/dev/null | grep -q active && CE pg stat 2>/dev/null | grep -Eq '^([0-9]+) pgs: \1 active\+clean' && { ok=1; break; }
    sleep 2
  done
  CE -v; CE -s; [ -n "$ok" ] || return 1
  local key m; key=$(CE auth get-key client.admin)
  for m in $W $R; do
    sudo mkdir -p $m && sudo mount -t ceph $SRV_IP:6789:/ $m -o name=admin,secret=$key,mds_namespace=lmcfs,noshare || return 1
  done
  mounted
  sudo sh -c 'ls /sys/kernel/debug/ceph/'   # two entries: two client instances
}
down() {
  local m
  # unmount while the cluster still answers, or the client hangs
  for m in $W $R; do mountpoint -q $m && sudo umount -f $m; sudo rmdir $m 2>/dev/null; done
  mountpoint -q $W || mountpoint -q $R && { echo "CephFS still mounted; leaving the cluster up"; return 1; }
  S "sudo docker rm -f $C >/dev/null; sudo rm -rf $T"
  drop_image
}
main "$@"
