#!/bin/bash
# Python vs Rust connector, part 2: 16 batches in flight at 50 % stores (CPU,
# latency) and the live-set sweep (reader memory, restart, store tail), on
# pNFS and CephFS. The deployed plugin must carry _native (rustval.sh).
cd "$(dirname "$0")"
source env.sh
for fs in ceph pnfs; do
  for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
  case $fs in
    pnfs) sudo bash pnfs.sh mount >/dev/null 2>&1; c=lattice; align=1048576 ;;
    ceph) sudo bash ceph.sh mount >/dev/null 2>&1; c=ceph; align=4194304 ;;
  esac
  echo "RP2_${fs}_MOUNT=$?"
  for b in 0 1; do
    for cl in ManifestFsL2Adapter ManifestFsNativeL2Adapter; do
      [ $b = 1 ] && cl=$( [ $cl = ManifestFsL2Adapter ] && echo ManifestFsNativeL2Adapter || echo ManifestFsL2Adapter )
      MFS_CLASS=$cl $LMC_PY ratio.py --fs $fs-w16-$cl-b$b --srvstats $c --align $align --kinds manifest_fs \
          --workers 16 --fracs 0.5 --blocks 1 --no-repeat 2>&1 | grep "^RATIO " | sed "s/^RATIO /RP2W $fs $cl b$b /" | cut -c1-260
    done
  done
  for cl in ManifestFsL2Adapter ManifestFsNativeL2Adapter; do
    MFS_CLASS=$cl $LMC_PY capsweep.py --fs $fs-cap-$cl --align 1048576 --sizes 8,128 2>&1 | grep "^CAP " | sed "s/^CAP /RP2C $fs $cl /" | cut -c1-400
  done
  echo "RP2_${fs}_DONE"
done
echo RP2_ALL_DONE
