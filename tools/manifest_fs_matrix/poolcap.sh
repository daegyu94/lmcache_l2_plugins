#!/bin/bash
# What nixl_store pool mode cannot do, against fs_native and manifest_fs, on
# POOLCAP_FS (pnfs, ceph or gluster), 8 and 16 MiB objects (128 MiB batches,
# L1 aligned to the object size: a NIXL pool page holds one object).
# (a) cross: ratio.py with every instance reading every instance's batches
#     (no --read-own; --allow-miss): hit_own / hit_other per adapter.
# (b) restart: poolcap.py, n1 closes and reopens; fraction of its own batches
#     that hit and load byte-exactly afterwards, and the reopen time.
# Result lines: "PC cross <fs> <size> <kind> <frac> {...}", "PC restart ...".
cd "$(dirname "$0")"
source env.sh
export LMC_NOFILE=65536
fs=${POOLCAP_FS:?set POOLCAP_FS=pnfs, ceph or gluster}
kinds=${POOLCAP_KINDS:-fs_native,nixl_pool,manifest_fs}
trap 'echo PC_ALL_DONE' EXIT
case $fs in
  pnfs) srv=lattice ;;
  ceph) srv=ceph ;;
  gluster) srv=gluster ;;
  *) echo "PC_BAD_FS $fs"; exit 1 ;;
esac
for s in nfs ceph gluster pnfs; do sudo bash $s.sh umount >/dev/null 2>&1; done
sudo bash $fs.sh mount >/dev/null 2>&1; echo "PC_${fs}_MOUNT=$?"
for mb in ${POOLCAP_MB:-8 16}; do
  kb=$((mb * 1024)); keys=$((128 / mb))
  $LMC_PY ratio.py --fs $fs-poolcap-${mb}m --srvstats $srv --align $((kb * 1024)) --kinds $kinds \
      --size-kb $kb --keys $keys --fracs ${POOLCAP_FRACS:-0,0.5} --blocks ${POOLCAP_BLOCKS:-2} --no-repeat \
      --secs ${POOLCAP_SECS:-15} --allow-miss --ready-timeout 20 2>&1 | $LMC_PY poolcap.py tag "PC cross $fs ${mb}m"
  $LMC_PY poolcap.py --fs $fs-poolcap-${mb}m --kinds $kinds --size-kb $kb --keys $keys \
      --batches ${POOLCAP_BATCHES:-4} 2>&1 | grep "^PC " | sed "s/^PC restart $fs-poolcap-${mb}m /PC restart $fs ${mb}m /"
  echo "PC_${fs}_${mb}m_DONE"
done
