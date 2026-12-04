#!/bin/bash
# pNFS without striping: all four instances read only n1's batches (a hot new
# prefix family from one server). fs_native vs manifest_fs with 4 (default)
# and 16 open segments per pool; data-server send balance sampled every 5 s.
# usage: skewdiag.sh   (env: LMC_DS_HOSTS="host:nic host:nic")
cd "$(dirname "$0")"
source env.sh
DS=${LMC_DS_HOSTS:?set LMC_DS_HOSTS}
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "SK_MOUNT=$?"
sample() {
  while :; do
    for e in $DS; do
      h=${e%%:*}; n=${e##*:}
      ssh -T $h "echo DSS \$(date +%s) $h \$(cat /sys/class/net/$n/statistics/tx_bytes)"
    done
    sleep 2
  done
}
for b in 0 1 2; do
  for v in fs_native mfs4 mfs16; do
    kind=$v; w=4; [ $v != fs_native ] && kind=manifest_fs; [ $v = mfs16 ] && w=16
    sample & SP=$!
    echo "SKV $v b$b start"
    MFS_WORKERS=$w $LMC_PY ratio.py --fs pnfs-skew-$v-b$b --srvstats lattice --align 1048576 --kinds $kind \
        --fracs 0 --blocks 1 --no-repeat --secs 20 --read-pools 1 --preload 16 2>&1 | grep "^RATIO " | cut -c1-200
    echo "SKV $v b$b end"
    kill $SP; wait $SP 2>/dev/null
  done
done
echo SK_DONE
