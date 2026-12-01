#!/bin/bash
# Switch from 2 instances on 2 hosts to one instance per host (LMC_NODE_HOSTS, one
# CX-7 port each): down the old netns with the old local.env, install
# local.env.1x4 on every host, up the new netns.
cd "$(dirname "$0")"
source env.sh
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
for i in 1 2 3 4; do sudo bash net.sh down $i; done
cp local.env.1x4 local.env
for h in $(echo $LMC_NODE_HOSTS | tr " " "\n" | sort -u | grep -vx "$(hostname)"); do scp -q local.env $h:$(pwd)/local.env; done
source env.sh
for i in 1 2 3 4; do sudo bash net.sh up $i; done
for i in 1 2 3 4; do on_node $i "ip netns exec lmcn$i ping -c1 -W2 $LMC_SERVER_IP >/dev/null && echo n$i up on \$(hostname)"; done
