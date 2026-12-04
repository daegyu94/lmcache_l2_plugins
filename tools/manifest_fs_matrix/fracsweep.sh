#!/bin/bash
# chunksweep.sh's store/load throughput at the store fractions it skipped
# (20/40/60/80 %), merged Python manifest_fs vs fs_native and
# nixl_store_dynamic: 8 and 16 MiB objects (64 / 128-token chunks of
# Llama-3.1-8B KV), 128 MiB batches, 15 s cells, 2 blocks, rotated order.
# FRAC_FS, FRAC_CHUNKS, FRAC_FRACS override. pNFS, CephFS, GlusterFS.
cd "$(dirname "$0")"
source env.sh
trap 'echo FR_ALL_DONE' EXIT
for fs in ${FRAC_FS:-pnfs ceph gluster}; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "FR_${fs}_MOUNT=$?"
  for chunk in ${FRAC_CHUNKS:-64 128}; do
    kb=$((chunk * 128)); keys=$((131072 / kb))
    $LMC_PY ratio.py --fs $fs-frac$chunk --srvstats $c --align $align --kinds fs_native,nixl_dyn,manifest_fs \
        --size-kb $kb --keys $keys --fracs ${FRAC_FRACS:-0.2,0.4,0.6,0.8} --blocks 2 --no-repeat --secs 15 \
        2>&1 | grep "^RATIO " | sed "s/^RATIO /FR $fs $((kb / 1024))m /" | cut -c1-260
  done
  echo "FR_${fs}_DONE"
done
