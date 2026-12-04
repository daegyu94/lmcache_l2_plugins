#!/bin/bash
# Object-size sweep: 4, 16, 64, 256 MiB objects, batches of about 128 MiB
# (32, 8, 2, 1 objects), about 1 GiB preloaded per instance; fs_native vs
# manifest_fs at 0/50/100 % stores, 15 s cells, 2 blocks; pNFS, CephFS, GlusterFS.
cd "$(dirname "$0")"
source env.sh
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "OS_${fs}_MOUNT=$?"
  for spec in 4:32:8 16:8:8 64:2:8 256:1:4; do
    IFS=: read mib keys pre <<< "$spec"
    $LMC_PY ratio.py --fs $fs-obj${mib}m --srvstats $c --align $align --kinds fs_native,manifest_fs \
        --size-kb $((mib * 1024)) --keys $keys --preload $pre --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 \
        2>&1 | grep "^RATIO " | sed "s/^RATIO /OS $fs ${mib}m /" | cut -c1-240
  done
  echo "OS_${fs}_DONE"
done
echo OS_ALL_DONE
