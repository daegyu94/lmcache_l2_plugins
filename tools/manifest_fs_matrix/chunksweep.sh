#!/bin/bash
# The plugin staged in LMC_STAGE (the merged Python manifest_fs) on the four
# node hosts: the serving replay with the shared-namespace fix, as in the PR
# (16-token chunks, 256-token prefix, 64-token suffix), then LMCache chunk
# sizes 16 / 64 / 256 tokens with Llama-3.1-8B's KV (32 layers, 8 KV heads,
# head size 128, fp16: 128 KiB per token; 2 / 8 / 32 MiB L2 objects): the
# replay (1024-token prefix, 256-token suffix, 40 prefixes, 4 workers, 1 GiB
# L1 per server, 120 s; the bench client's CPU copy limits it to a few
# requests/s, so compare hit ratios, not latency), and
# store/load throughput with 128 MiB batches (64 / 16 / 4 objects), 0/50/100 %
# stores, 2 blocks, rotated adapter order. pNFS, CephFS, GlusterFS.
cd "$(dirname "$0")"
source env.sh
bash deploy.sh || { echo CS_DEPLOY_FAILED; exit 1; }
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "CS_${fs}_MOUNT=$?"
  $LMC_PY replay.py --fs $fs-replay-pr 2>&1 | grep "^REPLAY " | sed "s/^REPLAY /CSR $fs pr /" | cut -c1-400
  for chunk in 16 64 256; do
    $LMC_PY replay.py --fs $fs-replay-c$chunk --chunk-tokens $chunk --layers 32 --prefix-tokens 1024 --suffix-tokens 256 \
        --prefixes 40 --secs 120 --threads 4 --l1-gb 1 2>&1 | grep "^REPLAY " | sed "s/^REPLAY /CSR $fs c$chunk /" | cut -c1-400
  done
  for chunk in 16 64 256; do
    kb=$((chunk * 128)); keys=$((131072 / kb))
    $LMC_PY ratio.py --fs $fs-chunk$chunk --srvstats $c --align $align --kinds fs_native,nixl_dyn,manifest_fs \
        --size-kb $kb --keys $keys --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 \
        2>&1 | grep "^RATIO " | sed "s/^RATIO /CST $fs c$chunk /" | cut -c1-240
  done
  echo "CS_${fs}_DONE"
done
echo CS_ALL_DONE
