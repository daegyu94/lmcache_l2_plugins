#!/bin/bash
# After chunksweep.sh and chunkpool.sh: (1) 32- and 128-token chunks (4 / 16
# MiB objects) with reads across instances, as chunksweep.sh; (2) mixed chunk
# sizes: instances 1-4 are models with 16 / 32 / 64 / 256-token chunks (2 / 4 /
# 8 / 32 MiB objects, 128 MiB batches) on one shared L2, each reading its own
# model's KV; (3) pNFS 16 / 64 / 256 again, now with latency CDFs. fs_native,
# nixl_store_dynamic, manifest_fs; 0/50/100 % stores, 15 s cells, 2 blocks.
cd "$(dirname "$0")"
source env.sh
mount_fs() {
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $1 in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "CM_${1}_MOUNT=$?"
}
run() {  # name tag ratio-args...
  local name=$1 tag=$2; shift 2
  $LMC_PY ratio.py --fs $name --srvstats $c --align $align --kinds fs_native,nixl_dyn,manifest_fs \
      --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 "$@" \
      2>&1 | grep "^RATIO " | sed "s/^RATIO /$tag /" | cut -c1-200
}
for fs in pnfs ceph gluster; do
  mount_fs $fs
  for chunk in 32 128; do
    kb=$((chunk * 128))
    run $fs-chunk$chunk "CMT $fs $((kb / 1024))m" --size-kb $kb --keys $((131072 / kb))
  done
  run $fs-chunkmix "CMX $fs mix" --size-kb 4096 --keys 32 --read-own --node-size-kb 2048,4096,8192,32768
  if [ $fs = ceph ]; then  # fs_native failed 420 L2 stores in chunksweep's 8 MiB replay: reproducible?
    $LMC_PY replay.py --fs $fs-replay-c64-again --chunk-tokens 64 --layers 32 --prefix-tokens 1024 --suffix-tokens 256 \
        --prefixes 40 --secs 120 --threads 4 --l1-gb 1 2>&1 | grep "^REPLAY " | sed "s/^REPLAY /CMR $fs 8m /" | cut -c1-300
  fi
  if [ $fs = pnfs ]; then
    for chunk in 16 64 256; do
      kb=$((chunk * 128))
      run $fs-chunkcdf$chunk "CMC $fs $((kb / 1024))m" --size-kb $kb --keys $((131072 / kb))
    done
  fi
  echo "CM_${fs}_DONE"
done
echo CM_ALL_DONE
