#!/bin/bash
# Why are manifest_fs loads ~10-20 ms slower at p50 than fs_native in mixed runs?
# 8 MiB objects (16 per 128 MiB batch), 0 / 20 / 50 % stores, 30 s cells, 2 blocks, pNFS and CephFS:
#   LL  all three adapters (merged Python manifest_fs, fs_native, nixl_store_dynamic)
#   LLN merged Python manifest_fs with its payload checks skipped on reads (--diag-nocheck)
#   LLR fixed Rust engine (RS_STAGE), same cells; merged stage redeployed after.
cd "$(dirname "$0")"
source env.sh
: "${RS_STAGE:?}" "${MERGED_STAGE:?}"
trap 'LMC_STAGE=$MERGED_STAGE bash deploy.sh >/dev/null && echo LL_MERGED_RESTORED; echo LL_ALL_DONE' EXIT
common="--size-kb 8192 --keys 16 --fracs ${LL_FRACS:-0,0.2,0.5} --blocks 2 --no-repeat --secs ${LL_SECS:-30}"
for fs in ${LL_FS:-pnfs ceph}; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
  esac
  echo "LL_${fs}_MOUNT=$?"
  LMC_STAGE=$MERGED_STAGE bash deploy.sh >/dev/null || { echo LL_DEPLOY_FAILED; exit 1; }
  $LMC_PY ratio.py --fs $fs-ll --srvstats $c --align $align --kinds fs_native,nixl_dyn,manifest_fs $common \
      2>&1 | grep "^RATIO " | sed "s/^RATIO /LL $fs /" | cut -c1-300
  $LMC_PY ratio.py --fs $fs-lln --srvstats $c --align $align --kinds manifest_fs --diag-nocheck $common \
      2>&1 | grep "^RATIO " | sed "s/^RATIO /LLN $fs /" | cut -c1-300
  LMC_STAGE=$RS_STAGE bash deploy.sh >/dev/null || { echo LL_DEPLOY_FAILED; exit 1; }
  $LMC_PY ratio.py --fs $fs-llr --srvstats $c --align $align --kinds manifest_fs $common \
      2>&1 | grep "^RATIO " | sed "s/^RATIO /LLR $fs /" | cut -c1-300
  echo "LL_${fs}_DONE"
done
