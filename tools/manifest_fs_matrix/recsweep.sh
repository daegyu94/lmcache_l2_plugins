#!/bin/bash
# Recovery and manifest-following cost by number of entries: 16 KiB objects,
# 64k / 256k / 1M / 4M entries per pool (1 / 4 / 16 / 64 GiB), four pools
# filling at once on pNFS; per size: n1's reopen (own log replay) and time
# until every pool's keys are visible again, log size, index memory, and 60 s
# of idle following (n1 CPU, server operations). Fixed Python engine
# (PY_STAGE) and fixed Rust engine (RS_STAGE).
cd "$(dirname "$0")"
source env.sh
trap 'echo REC_ALL_DONE' EXIT
: "${PY_STAGE:?}" "${RS_STAGE:?}" "${MERGED_STAGE:?}"
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "REC_pnfs_MOUNT=$?"
for v in py rs; do
  LMC_STAGE=$([ $v = rs ] && echo $RS_STAGE || echo $PY_STAGE) bash deploy.sh >/dev/null || { echo REC_DEPLOY_FAILED; exit 1; }
  $LMC_PY capsweep.py --fs pnfs-rec-$v --size-kb ${REC_KB:-16} --sizes ${REC_SIZES:-1,4,16,64} --align 1048576 \
      --idle-s 60 --srvstats lattice 2>&1 | grep "^CAP " | sed "s/^CAP /REC $v /" | cut -c1-3000
done
LMC_STAGE=$MERGED_STAGE bash deploy.sh >/dev/null && echo REC_MERGED_RESTORED
