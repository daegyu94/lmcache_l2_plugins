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
: "${LMC_SIDE:=/dev/shm/lmcmatrix}"        # side channel; shared by all hosts when multi-node
: "${LMC_NODE_HOSTS:=}"                    # multi-node: host of node 1..4, space separated
: "${LMC_SERVER_IP:=10.77.0.254}"          # DFS server address as the clients reach it

# Under sudo, run as the invoking user (whose ssh keys reach the other hosts).
as_user() { if [ "$(id -u)" = 0 ] && [ -n "${SUDO_USER:-}" ]; then sudo -u "$SUDO_USER" "$@"; else "$@"; fi; }

# Run a root shell command on node $1's host: locally, or through ssh when
# LMC_NODE_HOSTS puts the node on another host.
on_node() {
  local i=$1; shift
  local hosts=($LMC_NODE_HOSTS); local h=${hosts[$((i-1))]:-}
  if [ -n "$h" ] && [ "$h" != "$(hostname)" ]; then
    as_user ssh -T -o BatchMode=yes "$h" "sudo bash -c $(printf %q "$*")"
  else
    bash -c "$*"
  fi
}

# Multi-node: read-only host-netns mounts of the nodes on other hosts, at the
# same paths, so the driver can stat their pool files. usage: view_mounts <src> <type> [opts]
view_mounts() {
  [ -n "$LMC_NODE_HOSTS" ] || return 0
  local hosts=($LMC_NODE_HOSTS)
  for i in 1 2 3 4; do
    [ "${hosts[$((i-1))]}" = "$(hostname)" ] && continue
    m=$LMC_MNT/n$i; mkdir -p $m; mountpoint -q $m && umount $m
    mount -t $2 -o ro${3:+,$3} $1 $m || return 1
  done
}
