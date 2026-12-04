#!/bin/bash
# Why is RETRIEVE (an L1 -> client copy that never touches L2) about twice as
# slow on servers running manifest_fs? Replay in the PR configuration, one
# adapter at a time, and sample server 1 with py-spy: all threads, and only
# threads holding the GIL. Collapsed stacks go to $OUT.
cd "$(dirname "$0")"
source env.sh
OUT=${OUT:-$LMC_LOGS/profretrieve}
mkdir -p $OUT
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "PR_pnfs_MOUNT=$?"
for k in manifest_fs fs_native; do
  $LMC_PY replay.py --fs pnfs-prof --kinds $k --secs 90 2>&1 | grep "^REPLAY " | cut -c1-300 &
  rp=$!
  pid=""
  for _ in $(seq 120); do
    pid=$(pgrep -f "^$LMC_PY -c from lmcache.cli.main.* server --host $(printf "$LMC_NODE_IP" 1) " | head -1)
    [ -n "$pid" ] && break; sleep 1
  done
  sleep 35
  sudo $(dirname $LMC_PY)/py-spy record -p $pid -d 25 -r 200 -f raw -o $OUT/$k-all.txt --nonblocking >/dev/null 2>&1 &
  sudo $(dirname $LMC_PY)/py-spy record -p $pid -d 25 -r 200 -f raw --gil -o $OUT/$k-gil.txt --nonblocking >/dev/null 2>&1
  wait $rp
  echo "PR_${k}_DONE pid=$pid"
done
echo PR_ALL_DONE
