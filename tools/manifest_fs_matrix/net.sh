#!/bin/bash
# Four emulated client nodes: netns lmcn1..lmcn4, veth to bridge lmcbr0 on the host.
# Host (DFS server) = 10.77.0.254, node i = 10.77.0.i. Idempotent.
# usage: net.sh up | down | cut <i> | heal <i> | delay <i> <ms> | nodelay <i> (multi-node)
set -u
N=4
source "$(dirname "$0")/env.sh"
# Multi-node (LMC_NODE_HOSTS set): node i is netns lmcn<i> on host i, holding the
# physical port LMC_NODE_DEVS[i] with address LMC_NODE_IP % i. cut/heal drop all
# non-loopback traffic of that netns with iptables instead of a veth link down.
if [ -n "${LMC_NODE_HOSTS:-}" ]; then
  hosts=($LMC_NODE_HOSTS); devs=(${LMC_NODE_DEVS:-})
  i=${2:-}
  if [ -n "$i" ] && [ "${hosts[$((i-1))]}" != "$(hostname)" ]; then
    as_user ssh -T -o BatchMode=yes "${hosts[$((i-1))]}" "sudo bash $(printf '%q ' "$(realpath "$0")" "$@")"
    exit $?
  fi
  ns=lmcn$i
  case "$1" in
  up)
    dev=${devs[$((i-1))]}; ip=$(printf "$LMC_NODE_IP" $i)
    nmcli dev set $dev managed no 2>/dev/null || true
    ip netns list | grep -qw $ns || ip netns add $ns
    ip link show $dev >/dev/null 2>&1 && ip link set $dev netns $ns
    ip -n $ns addr replace $ip/24 dev $dev
    ip -n $ns link set $dev up
    ip -n $ns link set lo up
    ip netns exec $ns sh -c "echo lmcmatrix-n$i-$(hostname) > /sys/fs/nfs/net/nfs_client/identifier" 2>/dev/null || true
    ;;
  down) ip netns del $ns 2>/dev/null || true ;;  # the physical port returns to the host
  cut)
    ip netns exec $ns iptables -I INPUT ! -i lo -j DROP
    ip netns exec $ns iptables -I OUTPUT ! -o lo -j DROP
    ;;
  heal)
    ip netns exec $ns iptables -D INPUT ! -i lo -j DROP
    ip netns exec $ns iptables -D OUTPUT ! -o lo -j DROP
    ;;
  delay)  # added one-way delay on the node's port: net.sh delay <i> <ms>
    ip netns exec $ns tc qdisc replace dev ${devs[$((i-1))]} root netem delay ${3}ms limit 100000
    ;;
  nodelay) ip netns exec $ns tc qdisc del dev ${devs[$((i-1))]} root 2>/dev/null || true ;;
  esac
  exit 0
fi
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
