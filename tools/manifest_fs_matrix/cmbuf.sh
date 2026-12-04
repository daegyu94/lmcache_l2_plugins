#!/bin/bash
# CephFS replay with fs_native buffered. fs_native with use_odirect on CephFS
# takes statvfs f_bsize (4 MiB) as the O_DIRECT alignment: an object whose
# length is a multiple of 4 MiB (8 / 32 MiB) from an L1 buffer not 4 MiB
# aligned throws "O_DIRECT buffer address is not aligned", and the store fails
# (chunksweep: hit 0.39). use_odirect=false is fs_native's default.
cd "$(dirname "$0")"
source env.sh
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash ceph.sh mount >/dev/null 2>&1; echo "CB_ceph_MOUNT=$?"
for chunk in 64 256; do
  $LMC_PY replay.py --fs ceph-replay-c$chunk-buf --kinds fs_native_buf --chunk-tokens $chunk --layers 32 \
      --prefix-tokens 1024 --suffix-tokens 256 --prefixes 40 --secs 120 --threads 4 --l1-gb 1 \
      2>&1 | grep "^REPLAY " | sed "s/^REPLAY /CB ceph $((chunk * 128 / 1024))m /" | cut -c1-300
done
echo CB_ALL_DONE
