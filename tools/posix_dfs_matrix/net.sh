#!/bin/bash
# Four emulated client nodes: netns lmcn1..lmcn4, veth to bridge lmcbr0 on the host.
# Host (DFS server) = 10.77.0.254, node i = 10.77.0.i. Idempotent.
# usage: net.sh up | down | cut <i> | heal <i>
set -u
N=4
case "$1" in
up)
  ip link show lmcbr0 >/dev/null 2>&1 || ip link add lmcbr0 type bridge
  nmcli dev set lmcbr0 managed no 2>/dev/null || true
  ip addr replace 10.77.0.254/24 dev lmcbr0
  ip link set lmcbr0 up
  for i in $(seq 1 $N); do
    ns=lmcn$i
    ip netns list | grep -qw $ns || ip netns add $ns
    if ! ip link show lmcv${i}h >/dev/null 2>&1; then
      ip link add lmcv${i}h type veth peer name lmcv${i}n
      nmcli dev set lmcv${i}h managed no 2>/dev/null || true
      ip link set lmcv${i}n netns $ns
      ip link set lmcv${i}h master lmcbr0 up
    fi
    ip -n $ns addr replace 10.77.0.$i/24 dev lmcv${i}n
    ip -n $ns link set lmcv${i}n up
    ip -n $ns link set lo up
    # Distinct NFSv4 client owner per netns (else all four share one client id).
    ip netns exec $ns sh -c "echo lmcmatrix-n$i-$(cat /proc/sys/kernel/random/uuid) > /sys/fs/nfs/net/nfs_client/identifier" 2>/dev/null || true
  done
  ;;
down)
  for i in $(seq 1 $N); do
    ip link del lmcv${i}h 2>/dev/null || true
    ip netns del lmcn$i 2>/dev/null || true
  done
  ip link del lmcbr0 2>/dev/null || true
  ;;
cut)  ip link set lmcv${2}h down ;;
heal) ip link set lmcv${2}h up ;;
esac
