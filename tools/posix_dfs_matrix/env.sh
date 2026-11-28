#!/bin/bash
# Shared settings for the matrix scripts. Root-run scripts (sudo drops the
# environment) read overrides from local.env next to this file; KEY=VALUE lines.
HERE_ENV=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
[ -f "$HERE_ENV/local.env" ] && . "$HERE_ENV/local.env"
: "${LMC_WORK:=$HERE_ENV/work}"            # loop images and logs live here
: "${LMC_IMG_DIR:=$LMC_WORK/img}"
: "${LMC_LOGS:=$LMC_WORK/logs}"
: "${LMC_SRV:=/srv/lmcmatrix}"             # server-side export / brick mounts
: "${LMC_MNT:=/mnt/lmcdfs}"                # client mounts n1..n4
: "${LMC_UID:=${SUDO_UID:-$(id -u)}}"      # user the agents run as
: "${LMC_GID:=${SUDO_GID:-$(id -g)}}"
: "${LMC_PY:=python3}"                     # Python with lmcache and the plugin
: "${LMC_PYTHONPATH:=}"                    # extra import path for the agents
