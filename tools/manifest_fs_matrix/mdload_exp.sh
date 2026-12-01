#!/bin/bash
# Mixed fleet and time-to-visible while another tenant loads the metadata
# server (mdload.py on LMC_BG_HOSTS through their own host mounts).
# usage: mdload_exp.sh <nfs|ceph|gluster|pnfs>
# Background hosts use their own root-namespace NIC ports (not the instances').
cd "$(dirname "$0")"
source env.sh
fs=$1
BG_HOSTS=${LMC_BG_HOSTS:?set LMC_BG_HOSTS to the hosts that load the metadata server}
BG=/mnt/lmcache-l2/bg
D=$(cd ../.. && pwd)/tools/manifest_fs_matrix
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
if [ "$fs" = ceph ]; then
  sudo bash ceph.sh mount >/dev/null 2>&1; echo "MOUNT_EXIT=$?"
  key=$($LMC_CEPH_CMD auth get-key client.admin 2>/dev/null)
  src="$LMC_CEPH_MON:/"; opts="name=admin,secret=$key,mds_namespace=$LMC_CEPH_FS"; typ=ceph
  name=cephfs; srv=ceph; extra="--size-kb 4096 --align 4194304"
elif [ "$fs" = pnfs ]; then
  sudo bash pnfs.sh mount >/dev/null 2>&1; echo "MOUNT_EXIT=$?"
  src="$LMC_PNFS_MDS:/"; opts="vers=4.2,hard"; typ=nfs
  name=pnfs; srv=lattice; extra=""
elif [ "$fs" = gluster ]; then
  sudo bash gluster.sh mount >/dev/null 2>&1; echo "MOUNT_EXIT=$?"
  src="$LMC_SERVER_IP:/lmc"; opts="defaults"; typ=glusterfs
  name=gluster; srv=gluster; extra="--align 4096"
else
  sudo bash nfs.sh mount 4.2 >/dev/null; echo "MOUNT_EXIT=$?"
  src="$LMC_SERVER_IP:$LMC_SRV/nfs"; opts="vers=4.2,hard"; typ=nfs
  name=nfs42; srv=nfs; extra=""
fi
for h in $BG_HOSTS; do
  ssh -T $h "sudo mkdir -p $BG; mountpoint -q $BG || sudo mount -t $typ -o $opts $src $BG; sudo mkdir -p $BG/mdload-$h; sudo chown spark $BG/mdload-$h"
  rsync -a $D/mdload.py $h:/tmp/mdload.py
done
for level in none medium heavy; do  # none: baseline, same stages
  [ $level = none ] || for h in $BG_HOSTS; do
    if [ $level = medium ]; then args="--threads 16 --rate 1000"; else args="--threads 64"; fi
    ssh -T $h "nohup python3 /tmp/mdload.py $BG/mdload-$h $args > /tmp/mdload-$level.log 2>&1 < /dev/null & echo \$! > /tmp/mdload.pid"
  done
  [ $level = none ] || sleep 20
  $LMC_PY mixed.py --fs $name-md$level --srvstats $srv --secs 30 $extra; echo "MIXED_${level}_EXIT=$?"
  $LMC_PY vis.py --fs $name-md$level --reps 3 --kinds fs_native,manifest_fs,nixl_dyn $([ $fs = ceph ] && echo "--size-kb 4096 --align 4194304") $([ $fs = gluster ] && echo "--align 4096"); echo "VIS_${level}_EXIT=$?"
  [ $level = none ] || for h in $BG_HOSTS; do
    ssh -T $h 'kill $(cat /tmp/mdload.pid) 2>/dev/null; sleep 1; echo "$(hostname) $(tail -n 3 /tmp/mdload-'$level'.log | tr "\n" " ")"'
  done
done
for h in $BG_HOSTS; do ssh -T $h "sudo rm -rf $BG/mdload-$h; sudo umount $BG"; done
echo "MDLOAD_${fs}_DONE"
