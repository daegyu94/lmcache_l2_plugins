#!/bin/bash
# LMCache/lmcache_l2_plugins PR #14 (Rust engine) against the merged Python
# plugin on the four node hosts. PR14_STAGE and MERGED_STAGE are plugin trees
# (lmcache_l2_plugins/); the PR's engine wheel must already be installed in
# every host's venv. Per filesystem: scenarios through pr14_agent.py and the
# MP servers on the PR's adapter, then 2 blocks alternating Python and Rust:
# store/load mix (4 in flight: 0/50/100 % stores; 16 in flight: 50 %) and the
# serving replay (PR configuration); then the live-set sweep on pNFS and CephFS.
cd "$(dirname "$0")"
source env.sh
: "${PR14_STAGE:?}" "${MERGED_STAGE:?}"
use() { LMC_STAGE=$1 bash deploy.sh >/dev/null || { echo P14_DEPLOY_FAILED $1; exit 1; }; }
for fs in pnfs ceph gluster; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096 ;;
  esac
  echo "P14_${fs}_MOUNT=$?"
  use $PR14_STAGE
  LMC_AGENT=pr14_agent.py $LMC_PY scen.py --fs $fs-pr14 --counters $c --scen probe,1,2,3,5,6,7,7b; echo "P14SCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-pr14; echo "P14MP_${fs}_EXIT=$?"
  for b in 0 1; do
    for v in py rs; do
      [ $b = 1 ] && v=$( [ $v = py ] && echo rs || echo py )
      use $([ $v = rs ] && echo $PR14_STAGE || echo $MERGED_STAGE)
      $LMC_PY ratio.py --fs $fs-p14-$v-b$b --srvstats $c --align $align --kinds manifest_fs \
          --fracs 0,0.5,1 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /P14W4 $fs $v b$b /" | cut -c1-200
      $LMC_PY ratio.py --fs $fs-p14w16-$v-b$b --srvstats $c --align $align --kinds manifest_fs \
          --workers 16 --fracs 0.5 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /P14W16 $fs $v b$b /" | cut -c1-200
      $LMC_PY replay.py --fs $fs-p14replay-$v-b$b --kinds manifest_fs 2>&1 | grep "^REPLAY " | sed "s/^REPLAY /P14R $fs $v b$b /" | cut -c1-300
    done
  done
  if [ $fs != gluster ]; then
    for v in py rs; do
      use $([ $v = rs ] && echo $PR14_STAGE || echo $MERGED_STAGE)
      $LMC_PY capsweep.py --fs $fs-p14cap-$v --align 1048576 --sizes 8,128 2>&1 | grep "^CAP " | sed "s/^CAP /P14C $fs $v /" | cut -c1-200
    done
  fi
  echo "P14_${fs}_DONE"
done
use $MERGED_STAGE
echo P14_ALL_DONE
