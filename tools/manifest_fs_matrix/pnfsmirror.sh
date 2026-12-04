#!/bin/bash
# pNFS with two mirrors per file: the Lattice MDS places each new file on both
# data servers (placement_policy_enabled, default_mirror_count = 2) and the
# flex-files client writes both. First a check that a new file lands on both
# DSs; then 2 / 8 / 16 MiB and the in-server mix as without mirrors; then the
# MDS config is restored. Run on client1; the MDS is on server3.
cd "$(dirname "$0")"
source env.sh
trap 'echo PM_ALL_DONE' EXIT
MDS="ssh -T -o BatchMode=yes server3"
CONF=/etc/pnfs-mds/mds.conf
restore() {
  $MDS "sudo cp $CONF.pre-mirror $CONF && sudo systemctl restart pnfs-mds && sleep 5 && systemctl is-active pnfs-mds" \
      && echo PM_MDS_RESTORED
}
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
$MDS "sudo cp $CONF $CONF.pre-mirror && printf '%s\n' 'placement_policy_enabled = true' 'placement_policy = rr' \
    'default_stripe_count = 1' 'default_mirror_count = 2' 'prealloc_pool_size = 0' | sudo tee -a $CONF >/dev/null && sudo systemctl restart pnfs-mds \
    && sleep 5 && systemctl is-active pnfs-mds" || { echo PM_MDS_FAILED; restore; exit 1; }
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "PM_MOUNT=$?"
# A new 64 MiB file must appear, at full size, on both DSs.
count() { ssh $1 'sudo find /mnt/lmcache-l2/backing/nfs1/pnfs-ds/data -maxdepth 1 -type f -size +60M | wc -l'; }
b1=$(count server1); b2=$(count server2)
d=/mnt/lmcache-l2/dfs/n1/mirrorcheck; sudo -u '#'$LMC_UID mkdir -p $d
sudo -u '#'$LMC_UID dd if=/dev/urandom of=$d/f bs=1M count=64 oflag=direct status=none
sleep 3
a1=$(count server1); a2=$(count server2)
echo "PM_CHECK server1 $b1->$a1 server2 $b2->$a2"
sudo rm -rf $d
if [ $((a1 - b1)) -lt 1 ] || [ $((a2 - b2)) -lt 1 ]; then echo PM_NOT_MIRRORED; sudo bash pnfs.sh umount; restore; exit 1; fi
for kb in 2048 8192 16384; do
  $LMC_PY ratio.py --fs pnfs-mirror-$((kb / 1024))m --srvstats lattice --align 1048576 \
      --kinds fs_native,nixl_dyn,manifest_fs --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 \
      --size-kb $kb --keys $((131072 / kb)) 2>&1 | grep "^RATIO " | sed "s/^RATIO /PM $((kb / 1024))m /" | cut -c1-260
done
$LMC_PY ratio.py --fs pnfs-mirror-mix5 --srvstats lattice --align 1048576 --kinds fs_native,nixl_dyn,manifest_fs \
    --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 --size-kb 4096 --keys 32 --workers 5 \
    --mix-kb 2048,4096,8192,16384,32768 2>&1 | grep "^RATIO " | sed "s/^RATIO /PM mix5 /" | cut -c1-260
sudo bash pnfs.sh umount >/dev/null 2>&1
restore
