#!/bin/bash
# GlusterFS without replication: a temporary distribute volume "lmc1" on the
# same four NVMe brick filesystems as "lmc" (replica 2 + arbiter), new brick
# directories. 2 / 8 / 16 MiB objects, fs_native, nixl_store_dynamic,
# manifest_fs, 0/50/100 % stores, two blocks; then the volume and its brick
# directories are removed. "lmc" is not touched.
cd "$(dirname "$0")"
source env.sh
trap 'echo R1_ALL_DONE' EXIT
G="ssh -T -o BatchMode=yes server1 sudo gluster --mode=script"
B=/mnt/lmcache-l2/backing
BRICKS=""
for d in gluster0 gluster1; do for h in 192.0.2.19 192.0.2.21; do BRICKS="$BRICKS $h:$B/$d/brick-r1"; done; done
for s in server1 server2; do ssh $s "sudo mkdir -p $B/gluster0/brick-r1 $B/gluster1/brick-r1"; done
$G volume create lmc1 transport tcp $BRICKS force || { echo R1_CREATE_FAILED; exit 1; }
for o in performance.client-io-threads=off performance.strict-o-direct=on network.remote-dio=disable \
         performance.quick-read=off performance.io-cache=off performance.read-ahead=off \
         performance.write-behind=off performance.stat-prefetch=off performance.open-behind=off \
         performance.readdir-ahead=off performance.nl-cache=off performance.md-cache-timeout=0 \
         network.ping-timeout=20; do
  $G volume set lmc1 ${o%%=*} ${o#*=} >/dev/null || echo "R1_SET_FAILED $o"
done
$G volume start lmc1 >/dev/null && ssh server1 'sudo gluster volume info lmc1' | grep -E "^Type|Number of Bricks"
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo LMC_GLUSTER_VOL=lmc1 bash gluster.sh mount >/dev/null 2>&1; echo "R1_MOUNT=$?"
for kb in 2048 8192 16384; do
  $LMC_PY ratio.py --fs gluster-r1-$((kb / 1024))m --srvstats none --align 4096 \
      --kinds fs_native,nixl_dyn,manifest_fs --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 \
      --size-kb $kb --keys $((131072 / kb)) 2>&1 | grep "^RATIO " | sed "s/^RATIO /R1 $((kb / 1024))m /" | cut -c1-260
done
sudo bash gluster.sh umount >/dev/null 2>&1
$G volume stop lmc1 force >/dev/null; $G volume delete lmc1 >/dev/null && echo R1_VOLUME_DELETED
for s in server1 server2; do ssh $s "sudo rm -rf $B/gluster0/brick-r1 $B/gluster1/brick-r1" && echo "R1_BRICKS_REMOVED $s"; done
ssh server1 'sudo gluster volume list'
