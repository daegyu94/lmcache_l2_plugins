#!/bin/bash
# Lock-reach check on knfsd: an owner on n1 mounted with each option set, a
# reader on n2 mounted vers=4.2. The plugin refuses no mount by name; the reader
# must fail the owner's pool closed (peers_failed) only if the owner's lock does
# not reach the server. NFSv4 ignores nolock and local_lock (mountinfo shows
# local_lock=none), so every 4.2 owner must stay readable; a vers=3 mount whose
# lock call fails (no lockd) must be refused at start (ENOLCK).
# usage: sudo lockcheck.sh <out.jsonl>     (after net.sh up and nfs.sh up)
source "$(dirname "$0")/env.sh"
OUT=$1; SRV=$LMC_SRV/nfs; HERE=$(dirname "$0")
: > $OUT
mnt() {  # mnt <i> <opts>
  local m=$LMC_MNT/n$1; mkdir -p $m
  mountpoint -q $m && umount $m
  nsenter --net=/run/netns/lmcn$1 mount -t nfs -o $2,proto=tcp,hard 10.77.0.254:$SRV $m
}
for o in vers=4.2 vers=4.2,nolock vers=4.2,local_lock=posix vers=3; do
  mnt 1 $o && mnt 2 vers=4.2 || { echo "{\"opts\": \"$o\", \"mount\": \"failed\"}" >> $OUT; continue; }
  ns=lock_$(echo $o | tr ',=' '__')_$$
  bash $HERE/nx.sh 1 $LMC_PY -c "
import time
from lmcache_l2_plugins.posix_dfs.pool import OwnerPool
from lmcache_l2_plugins.posix_dfs.peers import register_pool
root = '$LMC_MNT/n1/$ns'
p = OwnerPool(root, 'owner', capacity_bytes=16 << 20, slab_bytes=16 << 20, nfiles=1,
              align_bytes=4096, grace_s=1.0, lease_s=6.0)
register_pool(root, 'owner')
time.sleep(12)
p.close()
" > $OUT.owner.log 2>&1 &
  owner=$!
  sleep 2
  res=$(bash $HERE/nx.sh 2 $LMC_PY -c "
import json, time
from lmcache_l2_plugins.posix_dfs.peers import PeerSet
s = PeerSet('$LMC_MNT/n2/$ns', 'reader', 0.1)
time.sleep(8)
st = s.status(); s.close()
print(json.dumps({k: st[k] for k in ('peers', 'peers_failed', 'contract_violation')}))
" 2>>$OUT.err | tail -1)
  wait $owner
  echo "{\"opts\": \"$o\", \"result\": ${res:-null}}" >> $OUT
done
umount $LMC_MNT/n1 $LMC_MNT/n2 2>/dev/null
cat $OUT
