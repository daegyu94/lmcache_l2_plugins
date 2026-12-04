#!/bin/bash
# Copy the plugin staged in LMC_STAGE over LMC_PYTHONPATH's on every node host.
cd "$(dirname "$0")"
source env.sh
SRC=${LMC_STAGE:?set LMC_STAGE}/
DST=$LMC_PYTHONPATH/lmcache_l2_plugins/
OTHERS=$(echo $LMC_NODE_HOSTS | tr " " "\n" | sort -u | grep -vx "$(hostname)")
rsync -a --delete --exclude __pycache__ $SRC $DST || exit 1
for h in $OTHERS; do rsync -az --delete --exclude __pycache__ $SRC $h:$DST || exit 1; done
echo "DEPLOYED $(md5sum $SRC/manifest_fs/pool.py | cut -c1-12)"
