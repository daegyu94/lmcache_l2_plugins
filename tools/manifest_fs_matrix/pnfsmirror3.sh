#!/bin/bash
# pNFS with two mirrors per file, on a patched Lattice MDS: the stock build's
# fused OPEN+LAYOUTGET create takes a pre-allocated single-DS placement and
# ignores default_mirror_count. The patched binary (built apart, in
# ~/workspace/user/pnfs-lattice-mirror on server3) skips the fused create
# when more than one DS is configured. For the test only: the service stops,
# the patched binary runs with a copy of mds.conf plus the mirror keys, and on
# any exit the binary is killed and the service started again. /etc and
# systemd are not changed.
cd "$(dirname "$0")"
source env.sh
MDS="ssh -T -o BatchMode=yes server3"
BIN=$WORK/pnfs-lattice-mirror/build-mirror/src/mds/pnfs-mds
restore() {
  sudo bash pnfs.sh umount >/dev/null 2>&1
  $MDS "sudo pkill -x -f '$BIN /tmp/mds-mirror.conf'; sleep 2; sudo systemctl start pnfs-mds; sleep 5; echo PM3_SERVICE=\$(systemctl is-active pnfs-mds)"
  echo PM3_ALL_DONE
}
trap restore EXIT
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
$MDS "cp /etc/pnfs-mds/mds.conf /tmp/mds-mirror.conf && printf '%s\n' 'placement_policy_enabled = true' 'placement_policy = rr' \
    'default_stripe_count = 1' 'default_mirror_count = 2' >> /tmp/mds-mirror.conf && sudo systemctl stop pnfs-mds && sleep 2 \
    && (sudo nohup $BIN /tmp/mds-mirror.conf > /tmp/mds-mirror.log 2>&1 &) && sleep 8 && pgrep -f '$BIN' >/dev/null && echo PM3_PATCHED_UP" \
    || { echo PM3_START_FAILED; exit 1; }
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "PM3_MOUNT=$?"
count() { ssh $1 'sudo find /mnt/lmcache-l2/backing/nfs1/pnfs-ds/data -maxdepth 1 -type f -size +60M | wc -l'; }
b1=$(count server1); b2=$(count server2)
d=$LMC_MNT/n1/mirrorcheck; sudo -u '#'$LMC_UID mkdir -p $d
sudo -u '#'$LMC_UID dd if=/dev/urandom of=$d/f bs=1M count=64 oflag=direct status=none; echo "PM3_DD=$?"
sleep 3
a1=$(count server1); a2=$(count server2)
echo "PM3_CHECK server1 $b1->$a1 server2 $b2->$a2"
sudo -u '#'$LMC_UID cmp <(sudo -u '#'$LMC_UID dd if=$d/f bs=1M iflag=direct status=none) $d/f && echo PM3_READBACK_OK
sudo rm -rf $d
if [ $((a1 - b1)) -lt 1 ] || [ $((a2 - b2)) -lt 1 ]; then echo PM3_NOT_MIRRORED; exit 1; fi
for kb in 2048 8192 16384; do
  $LMC_PY ratio.py --fs pnfs-mirror-$((kb / 1024))m --srvstats lattice --align 1048576 \
      --kinds fs_native,nixl_dyn,manifest_fs --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 \
      --size-kb $kb --keys $((131072 / kb)) 2>&1 | grep "^RATIO " | sed "s/^RATIO /PM3 $((kb / 1024))m /" | cut -c1-260
done
$LMC_PY ratio.py --fs pnfs-mirror-mix5 --srvstats lattice --align 1048576 --kinds fs_native,nixl_dyn,manifest_fs \
    --fracs 0,0.5,1 --blocks 2 --no-repeat --secs 15 --size-kb 4096 --keys 32 --workers 5 \
    --mix-kb 2048,4096,8192,16384,32768 2>&1 | grep "^RATIO " | sed "s/^RATIO /PM3 mix5 /" | cut -c1-260
