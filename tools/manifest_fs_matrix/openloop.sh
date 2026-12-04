#!/bin/bash
# Load latency at the same offered load (open loop, ratio.py --rate-gibps):
# batches arrive at a fixed rate whatever the tier's speed, latency counted
# from arrival. 8 MiB objects, 16 per batch, 8 buffers per instance, 20 % and
# 50 % stores, 30 s cells, 2 blocks; merged Python manifest_fs vs fs_native
# and nixl_store_dynamic. CephFS at 2 and 4 GiB/s offered (all 4 instances),
# pNFS at 4 and 8 GiB/s, GlusterFS at 2 and 4 GiB/s. OL_FS / OL_RATES_<fs> override.
cd "$(dirname "$0")"
source env.sh
trap 'echo OL_ALL_DONE' EXIT
for fs in ${OL_FS:-ceph pnfs}; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576; rates=${OL_RATES_pnfs:-4 8} ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304; rates=${OL_RATES_ceph:-2 4} ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096; rates=${OL_RATES_gluster:-2 4} ;;
  esac
  echo "OL_${fs}_MOUNT=$?"
  for r in $rates; do
    $LMC_PY ratio.py --fs $fs-ol$r --srvstats $c --align $align --kinds fs_native,nixl_dyn,manifest_fs \
        --size-kb 8192 --keys 16 --workers 8 --fracs 0.2,0.5 --blocks 2 --no-repeat --secs 30 --rate-gibps $r \
        2>&1 | grep "^RATIO " | sed "s/^RATIO /OL $fs r$r /"
  done
  echo "OL_${fs}_DONE"
done
