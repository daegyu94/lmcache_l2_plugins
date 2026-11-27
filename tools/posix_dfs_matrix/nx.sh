#!/bin/bash
# Run a command as LMC_UID in node i's network namespace (host mount namespace).
# usage: nx.sh <i> cmd...
source "$(dirname "$0")/env.sh"
i=$1; shift
exec sudo nsenter --net=/run/netns/lmcn$i setpriv --reuid=$LMC_UID --regid=$LMC_GID --init-groups \
  env HOME=$(getent passwd $LMC_UID | cut -d: -f6) PATH=/usr/bin:/bin \
  PYTHONPATH=$LMC_PYTHONPATH \
  CUDA_VISIBLE_DEVICES= LMCACHE_MATRIX_NODE=$i "$@"
