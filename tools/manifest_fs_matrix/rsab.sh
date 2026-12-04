#!/bin/bash
# Fixed Python engine (PY_STAGE, python-fixes-v2) against the fixed Rust
# engine (RS_STAGE, rust-swap-fixes; its wheel installed in every venv).
# Per filesystem: scenarios and MP servers on the Rust engine (6l needs the
# Python write path), then two blocks alternating engines: store/load mix
# (0/50/100 % stores) at each object size, 16 in flight at 50 %, and the
# serving replay with 2 and 8 client threads per server.
cd "$(dirname "$0")"
source env.sh
trap 'echo RS_ALL_DONE' EXIT
: "${PY_STAGE:?}" "${RS_STAGE:?}" "${MERGED_STAGE:?}"
use() { LMC_STAGE=$1 bash deploy.sh >/dev/null || { echo RS_DEPLOY_FAILED $1; exit 1; }; }
for fs in ${RS_FS:-pnfs ceph gluster}; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576; sizes="4096 8192 16384 32768" ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304; sizes="8192 16384" ;;
    gluster) sudo bash gluster.sh mount >/dev/null 2>&1; c=gluster; align=4096; sizes="8192 16384" ;;
  esac
  echo "RS_${fs}_MOUNT=$?"
  use $RS_STAGE
  LMC_AGENT=pr14_agent.py $LMC_PY scen.py --fs $fs-rsfix --counters $c --scen probe,1,2,3,5,6,7,7b,ops; echo "RSSCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-rsfix; echo "RSMP_${fs}_EXIT=$?"
  for b in 0 1; do
    for v in py rs; do
      [ $b = 1 ] && v=$( [ $v = py ] && echo rs || echo py )
      use $([ $v = rs ] && echo $RS_STAGE || echo $PY_STAGE)
      for kb in $sizes; do
        $LMC_PY ratio.py --fs $fs-rs-$v-$((kb / 1024))m-b$b --srvstats $c --align $align --kinds manifest_fs \
            --size-kb $kb --keys $((131072 / kb)) --fracs 0,0.5,1 --blocks 1 --no-repeat --secs 15 2>&1 \
            | grep "^RATIO " | sed "s/^RATIO /RSW $fs $v $((kb / 1024))m b$b /" | cut -c1-260
      done
      $LMC_PY ratio.py --fs $fs-rsw16-$v-b$b --srvstats $c --align $align --kinds manifest_fs --size-kb 8192 --keys 16 \
          --workers 16 --fracs 0.5 --blocks 1 --no-repeat --secs 15 2>&1 | grep "^RATIO " | sed "s/^RATIO /RSW16 $fs $v b$b /" | cut -c1-260
      for t in 2 8; do
        $LMC_PY replay.py --fs $fs-rsreplay-$v-t$t-b$b --kinds manifest_fs --threads $t 2>&1 \
            | grep "^REPLAY " | sed "s/^REPLAY /RSR $fs $v t$t b$b /" | cut -c1-300
      done
    done
  done
  echo "RS_${fs}_DONE"
done
use $MERGED_STAGE && echo RS_MERGED_RESTORED
