#!/bin/bash
# pNFS flex files with the Lattice MDS (github.com/PEAK-AIO/pnfs-lattice), laid
# out as on the cluster: RonDB catalogue, one MDS with transient_state_cache,
# two knfsd data servers, NFSv4.2 clients. On one host the MDS and RonDB run in
# netns lmcmds (10.77.0.253 on lmcbr0) so the MDS can own port 2049 there; the
# data servers are ds0 and ds1 under nfs.sh's knfsd export.
# usage: lattice.sh up | mount | umount | down   (needs net.sh up, nfs.sh up)
# local.env: LMC_LATTICE_BIN (pnfs-mds built with -DENABLE_RONDB=ON),
#   LMC_RONDB (unpacked RonDB 26.02 tarball), LMC_LATTICE_LIBS (extra library
#   path, e.g. libntirpc unpacked without installing; may be empty).
# `down` deletes the catalogue and the data server files: every `up` starts
# empty (a new catalogue restarts file ids, whose DS file names would collide).
set -u
source "$(dirname "$0")/env.sh"
: "${LMC_LATTICE_BIN:?set LMC_LATTICE_BIN in local.env}"
: "${LMC_RONDB:?set LMC_RONDB in local.env}"
: "${LMC_LATTICE_LIBS:=}"
NS=lmcmds
IP=10.77.0.253
DS=$LMC_SRV/nfs
RUN=$LMC_WORK/lattice
LIBS=$LMC_RONDB/lib${LMC_LATTICE_LIBS:+:$LMC_LATTICE_LIBS}
in_ns() { nsenter --net=/run/netns/$NS "$@"; }
# RonDB runs in a cgroup capped at 4 GiB: past the cap only RonDB is killed.
capped() { systemd-run --scope -q -p MemoryMax=4G -p MemorySwapMax=0 "$@"; }

case "$1" in
up)
  mountpoint -q $DS || { echo "lattice.sh: run nfs.sh up first" >&2; exit 1; }
  ip netns list | grep -qw $NS || ip netns add $NS
  if ! ip link show lmcvmh >/dev/null 2>&1; then
    ip link add lmcvmh type veth peer name lmcvmn
    nmcli dev set lmcvmh managed no 2>/dev/null || true
    ip link set lmcvmn netns $NS
    ip link set lmcvmh master lmcbr0 up
  fi
  ip -n $NS addr replace $IP/24 dev lmcvmn
  ip -n $NS link set lmcvmn up
  ip -n $NS link set lo up
  systemctl start nfs-mountd   # the MDS mounts the data servers with NFSv3
  mkdir -p $RUN/rondb/mgm $RUN/rondb/data $DS/ds0 $DS/ds1
  # This runs as root and may create LMC_WORK first; the driver writes logs there.
  mkdir -p $LMC_LOGS && chown $LMC_UID:$LMC_GID $LMC_WORK $LMC_LOGS
  chown -R $LMC_UID:$LMC_GID $RUN/rondb
  # RonDB: one management node and one data node on the netns loopback.
  cat > $RUN/rondb/config.ini <<EOF
[ndb_mgmd]
NodeId=65
HostName=127.0.0.1
DataDir=$RUN/rondb/mgm
[ndbd default]
NoOfReplicas=1
DataDir=$RUN/rondb/data
# RonDB sizes itself to almost all host memory unless capped (an uncapped
# ndbmtd reached 94 GiB RSS here and was OOM-killed with the session).
# Explicit sizes (as scripts/rondb-mem-config.sh --manual for 4 GiB): the
# automatic mode needs more than 3 GiB in total.
AutomaticMemoryConfig=0
DataMemory=1280M
DiskPageBufferMemory=512M
SharedGlobalMemory=256M
RedoBuffer=64M
TransactionMemory=128M
NumCPUs=4
[ndbd]
NodeId=1
HostName=127.0.0.1
[api]
[api]
[api]
[api]
[api]
EOF
  if ! in_ns $LMC_RONDB/bin/ndb_mgm -c 127.0.0.1:1186 -e show >/dev/null 2>&1; then
    capped nsenter --net=/run/netns/$NS setpriv --reuid=$LMC_UID --regid=$LMC_GID --init-groups setsid $LMC_RONDB/bin/ndb_mgmd -f $RUN/rondb/config.ini \
      --configdir=$RUN/rondb/mgm --initial --nodaemon \
      > $RUN/rondb/mgmd.log 2>&1 < /dev/null &
    sleep 3
    capped nsenter --net=/run/netns/$NS setpriv --reuid=$LMC_UID --regid=$LMC_GID --init-groups setsid $LMC_RONDB/bin/ndbmtd -c 127.0.0.1:1186 --initial --nodaemon \
      > $RUN/rondb/ndbmtd.log 2>&1 < /dev/null &
  fi
  for _ in $(seq 150); do
    in_ns $LMC_RONDB/bin/ndb_mgm -c 127.0.0.1:1186 -e "1 status" 2>/dev/null | grep -q ": started" && break
    pgrep -x ndbmtd >/dev/null || break
    sleep 2
  done
  in_ns $LMC_RONDB/bin/ndb_mgm -c 127.0.0.1:1186 -e "1 status" 2>/dev/null | grep -q ": started" \
    || { echo "lattice.sh: RonDB data node did not start; see $RUN/rondb/ndbmtd.log" >&2; exit 1; }
  in_ns env LD_LIBRARY_PATH=$LIBS $LMC_RONDB/bin/ndb_index_stat \
    -c 127.0.0.1:1186 --sys-create-if-not-exist >/dev/null 2>&1 || true
  for d in 0 1; do
    m=$RUN/ds$d; mkdir -p $m
    mountpoint -q $m || in_ns mount -t nfs -o vers=3,proto=tcp,hard 10.77.0.254:$DS/ds$d $m || exit 1
  done
  cat > $RUN/rondb.conf <<EOF
connect_string = 127.0.0.1:1186
schema_name = pnfs_mds
EOF
  cat > $RUN/mds.conf <<EOF
mds_id = 1
hostname = $IP
nfs_port = 2049
grpc_port = 50051
catalogue_backend = rondb
catalogue_backend_conf = $RUN/rondb.conf
worker_threads = 8
inline_enabled = false
lease_time_sec = 90
grace_period_sec = 0
ds_heartbeat_ms = 5000
cluster_size = 1
cluster_bind_addr = $IP
inode_cache_size = 32768
transient_state_cache = true
ds_count = 2
ds[0] = 10.77.0.254:$DS/ds0
ds[1] = 10.77.0.254:$DS/ds1
ds_mount_path_fmt = $RUN/ds%u
EOF
  pkill -f "^$LMC_LATTICE_BIN " 2>/dev/null; sleep 1
  in_ns env LD_LIBRARY_PATH=$LIBS setsid $LMC_LATTICE_BIN $RUN/mds.conf \
    > $RUN/mds.log 2>&1 < /dev/null &
  for _ in $(seq 60); do
    in_ns ss -ltn | grep -q ":2049 " && break
    sleep 1
  done
  in_ns ss -ltn | grep -q ":2049 " || { echo "lattice.sh: MDS did not start; see $RUN/mds.log" >&2; exit 1; }
  echo "Lattice MDS on $IP:2049 (log $RUN/mds.log, metrics: ip netns exec $NS curl localhost:9090/metrics)"
  ;;
mount)
  for i in 1 2 3 4; do
    m=$LMC_MNT/n$i; mkdir -p $m
    mountpoint -q $m && umount $m
    nsenter --net=/run/netns/lmcn$i mount -t nfs -o vers=4.2,proto=tcp,hard $IP:/ $m || exit 1
  done
  chown $LMC_UID:$LMC_GID $LMC_MNT/n1   # the agents create namespaces at the root
  grep -c 'pnfs=LAYOUT_FLEX_FILES' /proc/self/mountstats | sed 's/^/flexfiles mounts: /'
  ;;
umount)
  for i in 1 2 3 4; do umount $LMC_MNT/n$i 2>/dev/null || umount -f -l $LMC_MNT/n$i 2>/dev/null; done
  ;;
down)
  bash "$0" umount
  pkill -f "^$LMC_LATTICE_BIN " 2>/dev/null; sleep 2
  pkill -9 -f "^$LMC_LATTICE_BIN " 2>/dev/null
  for d in 0 1; do umount $RUN/ds$d 2>/dev/null || umount -f -l $RUN/ds$d 2>/dev/null; done
  in_ns $LMC_RONDB/bin/ndb_mgm -c 127.0.0.1:1186 -e shutdown >/dev/null 2>&1
  sleep 3
  # shutdown can leave the management node running
  pkill -x ndbmtd 2>/dev/null; pkill -x ndb_mgmd 2>/dev/null; sleep 1
  rm -rf "${RUN:?}/rondb" "${DS:?}/ds0" "${DS:?}/ds1"
  ip link del lmcvmh 2>/dev/null || true
  ip netns del $NS 2>/dev/null || true
  ;;
esac
