#!/bin/bash
# PR A (Python fixes on upstream main): scenarios and MP servers on pNFS and
# CephFS, then the merged plugin back in place.
cd "$(dirname "$0")"
source env.sh
: "${PRA_STAGE:?}" "${MERGED_STAGE:?}"
LMC_STAGE=$PRA_STAGE bash deploy.sh >/dev/null || { echo PRA_DEPLOY_FAILED; exit 1; }
echo PRA_DEPLOYED
for fs in pnfs ceph; do  # PRA_FS ignored: both, on the final head
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph ;;
  esac
  echo "PRA_${fs}_MOUNT=$?"
  $LMC_PY scen.py --fs $fs-pra${PRA_TAG:-} --counters $c --scen probe,1,2,3,5,6,6l,7,7b,ops; echo "PRASCEN_${fs}_EXIT=$?"
  [ $fs = ceph ] && sudo bash ceph.sh mount >/dev/null 2>&1
  $LMC_PY mp.py --fs $fs-pra${PRA_TAG:-}; echo "PRAMP_${fs}_EXIT=$?"
done
LMC_STAGE=$MERGED_STAGE bash deploy.sh >/dev/null && echo PRA_MERGED_RESTORED
echo PRA_ALL_DONE
