#!/bin/bash
# Final pass, one instance per host: scenarios, MP, throughput, cross-node,
# mixed fleet (3 blocks, rotated adapter order) and the store/load ratio
# sweep (3 blocks) on NFS 4.2, CephFS and GlusterFS. Records the topology.
cd "$(dirname "$0")"
source env.sh
[ -d "$LMC_LOGS" ] && mv "$LMC_LOGS" "$LMC_LOGS-$(date +%Y%m%d-%H%M)"
mkdir -p "$LMC_LOGS"
{ echo "plugin $(git -C ../.. rev-parse HEAD)"; echo "lmcache $(git -C ${LMC_LMCACHE_SRC:-.} rev-parse HEAD)"
  cat local.env; for i in 1 2 3 4; do on_node $i "echo n$i \$(hostname) \$(ip netns exec lmcn$i ip -br -4 a | grep -v ^lo)"; done
} > "$LMC_LOGS/topology.txt" 2>&1
um() { for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done; }
mixed3() {  # fs, srvstats, extra args
  for order in fs_native,nixl_dyn,manifest_fs nixl_dyn,manifest_fs,fs_native manifest_fs,fs_native,nixl_dyn; do
    $LMC_PY mixed.py --fs $1 --srvstats $2 --secs 30 --kinds $order "${@:3}"
  done
}
# NFS is left out of the final pass (pNFS runs separately once its MDS is up).
um; sudo bash ceph.sh mount >/dev/null 2>&1; echo "X4_CEPH_MOUNT=$?"
LMC_ALIGN=4194304 bash run_fs.sh cephfs ceph; sudo bash ceph.sh mount >/dev/null 2>&1
mixed3 cephfs ceph --size-kb 4096 --align 4194304
$LMC_PY ratio.py --fs cephfs --srvstats ceph --align 4194304; echo "X4_CEPH_DONE"
um; sudo bash gluster.sh mount >/dev/null 2>&1; echo "X4_GLUSTER_MOUNT=$?"
bash run_fs.sh gluster gluster
mixed3 gluster gluster --align 4096
$LMC_PY ratio.py --fs gluster --srvstats gluster --align 4096; echo "X4_GLUSTER_DONE"
um
