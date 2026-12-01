#!/bin/bash
# pNFS data-server balance during load-only runs: per data server, the bytes
# of files in its Lattice data directory and its NIC's transmitted bytes,
# sampled every 5 s, for fs_native and manifest_fs.
# usage: dsdiag.sh   (env: LMC_DS_HOSTS="host:nic host:nic", LMC_DS_DIR)
cd "$(dirname "$0")"
source env.sh
DS=${LMC_DS_HOSTS:?set LMC_DS_HOSTS, e.g. "ds1:eth1 ds2:eth1"}
DIR=${LMC_DS_DIR:?set LMC_DS_DIR to the data servers export directory}/data
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash pnfs.sh mount >/dev/null 2>&1; echo "DS_MOUNT=$?"
sample() {
  while :; do
    for e in $DS; do
      h=${e%%:*}; n=${e##*:}
      ssh -T $h "echo DSS \$(date +%s) $h \$(find $DIR -type f | wc -l) \$(du -sb $DIR | cut -f1) \$(cat /sys/class/net/$n/statistics/tx_bytes) \$(find $DIR -type f -size +100M | wc -l)"
    done
    sleep 5
  done
}
for kind in fs_native manifest_fs; do
  sample & SP=$!
  echo "DSKIND $kind start"
  $LMC_PY ratio.py --fs pnfs-dsdiag-$kind --srvstats lattice --align 1048576 --kinds $kind \
      --fracs 0 --blocks 1 --no-repeat --secs 20 2>&1 | grep -E "^RATIO " | cut -c1-200
  echo "DSKIND $kind end"
  kill $SP; wait $SP 2>/dev/null
done
echo DSDIAG_DONE
