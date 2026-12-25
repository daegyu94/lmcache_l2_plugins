#!/bin/bash
# manifest_fs on NFS 4.2: the server's knfsd exports a tmpfs; two nosharecache mounts here.
# env: SRV_SSH SRV_IP (see 2node_common.sh), SUBNET (CIDR allowed to mount).  up|run|down|all
FS=nfs; source "$(dirname "$0")/2node_common.sh"
: "${SUBNET:?}"
X=/srv/mfs-export
up() {
  S "[ ! -e $X ]" || { echo "$X exists on the server: run down first"; return 3; }
  S "sudo mkdir -p $X && sudo mount -t tmpfs -o size=32g,mode=0777 tmpfs $X &&
     sudo exportfs -o rw,sync,no_subtree_check,no_root_squash,fsid=7702 $SUBNET:$X" || return 1
  local m
  for m in $W $R; do
    sudo mkdir -p $m && sudo mount -t nfs4 -o vers=4.2,proto=tcp,hard,nosharecache,rsize=1048576,wsize=1048576 $SRV_IP:$X $m || return 1
  done
  mounted
  S 'echo "nfsd threads: $(sudo cat /proc/fs/nfsd/threads), clients: $(sudo ls /proc/fs/nfsd/clients | wc -l)"'
}
down() {
  local m
  for m in $W $R; do mountpoint -q $m && sudo umount $m; sudo rmdir $m 2>/dev/null; done
  S "sudo exportfs -u $SUBNET:$X; for i in 1 2 3 4 5 6; do sudo umount $X && break; sleep 5; done; mountpoint -q $X || sudo rmdir $X"
}
main "$@"
