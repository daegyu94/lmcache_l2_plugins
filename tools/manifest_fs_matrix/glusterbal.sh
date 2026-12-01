#!/bin/bash
# GlusterFS load-only, manifest_fs with 4 and 16 open segments per pool and
# fs_native, while sampling the two data servers' send counters (AFR picks
# the replica a file is read from by its gfid: few large files may split
# unevenly). usage: glusterbal.sh  (env: LMC_DS_HOSTS="host:nic host:nic")
cd "$(dirname "$0")"
source env.sh
DS=${LMC_DS_HOSTS:?set LMC_DS_HOSTS}
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash gluster.sh mount >/dev/null 2>&1; echo "GB_MOUNT=$?"
$LMC_GLUSTER_CMD volume get lmc cluster.read-hash-mode 2>/dev/null | tail -1 | sed 's/^/GB_OPT /'
sample() {
  while :; do
    for e in $DS; do
      h=${e%%:*}; n=${e##*:}
      ssh -T $h "echo DSS \$(date +%s) $h \$(cat /sys/class/net/$n/statistics/tx_bytes)"
    done
    sleep 2
  done
}
for b in 0 1 2 3; do
  for v in mfs4 mfs16 fs_native; do
    [ $v = fs_native ] && [ $b -ge 2 ] && continue
    kind=manifest_fs; w=4; [ $v = fs_native ] && kind=fs_native; [ $v = mfs16 ] && w=16
    sample & SP=$!
    echo "SKV $v b$b start"
    MFS_WORKERS=$w $LMC_PY ratio.py --fs gluster-bal-$v-b$b --srvstats gluster --align 4096 --kinds $kind \
        --fracs 0 --blocks 1 --no-repeat --secs 20 2>&1 | grep "^RATIO " | cut -c1-200
    echo "SKV $v b$b end"
    kill $SP; wait $SP 2>/dev/null
  done
done
echo GB_DONE
