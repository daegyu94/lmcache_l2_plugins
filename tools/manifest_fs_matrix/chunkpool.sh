#!/bin/bash
# chunksweep.sh's chunk sizes with nixl_store pool mode: each instance reads
# only what it stored (a NIXL pool is one instance's), so fs_native and
# manifest_fs run the same way here. Chunks at Llama-3.1-8B
# KV (16 / 32 / 64 / 128 / 256 tokens: 2 / 4 / 8 / 16 / 32 MiB objects, 128 MiB
# batches); L1 aligned to the object size
# (a NIXL pool page holds one object); 48 GiB of pool per instance
# (24576 / 12288 / 6144 / 3072 / 1536 slots); 0/50/100 % stores, 15 s cells, 2 blocks.
cd "$(dirname "$0")"
source env.sh
export LMC_NOFILE=65536
trap 'echo CP_ALL_DONE' EXIT
for fs in ${CP_FS:-pnfs ceph gluster}; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster ;;
  esac
  echo "CP_${fs}_MOUNT=$?"
  for chunk in ${CP_CHUNKS:-16 32 64 128 256}; do
    kb=$((chunk * 128)); keys=$((131072 / kb)); slots=$((49152 * 1024 / kb))
    $LMC_PY ratio.py --fs $fs-chunkpool$chunk --srvstats $c --align $((kb * 1024)) \
        --kinds fs_native,nixl_pool,manifest_fs --read-own --nixl-pool-size $slots \
        --size-kb $kb --keys $keys --fracs ${CP_FRACS:-0,0.5,1} --blocks ${CP_BLOCKS:-2} --no-repeat --secs ${CP_SECS:-15} \
        2>&1 | grep "^RATIO " | sed "s/^RATIO /CPT $fs $((kb / 1024))m /" | cut -c1-240
  done
  echo "CP_${fs}_DONE"
done
