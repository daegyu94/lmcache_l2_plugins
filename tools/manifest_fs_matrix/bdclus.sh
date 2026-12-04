#!/bin/bash
# Store/load latency breakdown (breakdown.py) of the merged Python engine on
# each filesystem, one pool on node 1: where a store's time goes (checks,
# object writes, manifest append + fdatasync) and a load's (lookup, read,
# checks), with 1 and 4 writers (group commit).
cd "$(dirname "$0")"
source env.sh
trap 'echo BD_ALL_DONE' EXIT
for fs in ${BD_FS:-pnfs ceph gluster}; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  sudo bash $fs.sh mount >/dev/null 2>&1; echo "BD_${fs}_MOUNT=$?"
  ns=$LMC_MNT/n1/bd_${fs}_$(date +%s)
  bash nx.sh 1 $LMC_PY $(pwd)/breakdown.py $ns --sizes ${BD_SIZES:-4,8,16,32} --batches ${BD_BATCHES:-20} \
      --writers 1,4 2>&1 | grep "^BD " | sed "s/^BD /BD $fs /"
  sudo rm -rf $ns
done
