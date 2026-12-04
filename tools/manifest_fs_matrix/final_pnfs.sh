#!/bin/bash
# pNFS (Lattice flex-files MDS, RonDB catalogue) pass, one
# instance per host: same stages as final_1x4.sh. Logs go next to them.
cd "$(dirname "$0")"
source env.sh
echo "pnfs mds $LMC_PNFS_MDS catalogue rondb" >> "$LMC_LOGS/topology.txt"
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "X4_PNFS_MOUNT=$?"
bash run_fs.sh pnfs lattice
for order in fs_native,nixl_dyn,manifest_fs nixl_dyn,manifest_fs,fs_native manifest_fs,fs_native,nixl_dyn; do
  $LMC_PY mixed.py --fs pnfs --srvstats lattice --secs 30 --kinds $order
done
$LMC_PY ratio.py --fs pnfs --srvstats lattice --align 1048576; echo "X4_PNFS_DONE"
sudo bash pnfs.sh umount >/dev/null 2>&1
