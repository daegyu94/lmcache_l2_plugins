#!/bin/bash
# NFS: the mixed fleet run on the default mount, then file-per-key adapters
# again with negative lookups not cached (lookupcache=positive), which buys
# fast visibility with a LOOKUP RPC per miss.
cd "$(dirname "$0")"
source env.sh
sudo bash nfs.sh mount 4.2 >/dev/null; echo "MOUNT_DEFAULT_EXIT=$?"
$LMC_PY mixed.py --fs nfs42 --srvstats nfs --secs 60; echo "MIXED_DEFAULT_EXIT=$?"
sudo bash nfs.sh mount 4.2 lookupcache=positive >/dev/null; echo "MOUNT_POSITIVE_EXIT=$?"
$LMC_PY vis.py --fs nfs42-lcpos --reps 3 --kinds fs_native,nixl_dyn; echo "VIS_POSITIVE_EXIT=$?"
$LMC_PY mixed.py --fs nfs42-lcpos --srvstats nfs --secs 60 --kinds fs_native,nixl_dyn; echo "MIXED_POSITIVE_EXIT=$?"
sudo bash nfs.sh mount 4.2 >/dev/null; echo "MOUNT_RESTORE_EXIT=$?"
