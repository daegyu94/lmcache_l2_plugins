# Sourced by 2node_<fs>.sh: storage server over ssh, client mounts here, and the run matrix.
# env: SRV_SSH  ssh target of the storage server (passwordless sudo)
#      SRV_IP   its address on the data network
#      PILOT    directory with reuse_nfs.py and site-reuse (default: pilots; point it at a
#               copy to keep one engine build across filesystems)
set -u
D=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd); P=$(dirname "$D")
: "${SRV_SSH:?}" "${SRV_IP:?}"
W=/mnt/mfs2n/$FS/w; R=/mnt/mfs2n/$FS/r
PY=${PY:-$HOME/workspace/LMCache-next/.venv/bin/python}
LMC=${LMC:-$HOME/workspace/LMCache}
PILOT=${PILOT:-$P}; PLUGIN=${PLUGIN:-$P/../reuse}
OUT=${OUT:-$D/2node_$FS.out}; ERR=${OUT%.out}.err
S() { ssh -o BatchMode=yes "$SRV_SSH" "$@"; }
DEV=$(ip route get "$SRV_IP" | sed -n 's/.* dev \([^ ]*\).*/\1/p')
# the server's image: pulled only if missing, and then removed again by down
pull_image() { S 'sudo docker image inspect ubuntu:24.04 >/dev/null 2>&1 || { sudo docker pull -q ubuntu:24.04 && touch /var/tmp/mfs2n_pulled; }'; }
drop_image() { S '[ ! -f /var/tmp/mfs2n_pulled ] || { sudo docker rmi ubuntu:24.04 >/dev/null && rm /var/tmp/mfs2n_pulled; }'; }
mounted() {  # two mounts made; open the writer's root to this user and show the peers
  sudo chown "$(id -u):$(id -g)" $W && grep " /mnt/mfs2n/$FS/" /proc/mounts | sed 's/secret=[^,]*//'
  echo "data device: $DEV"; ss -tn | awk -v ip="$SRV_IP" 'NR>1 && index($5, ip":"){print "tcp " $4 " -> " $5}'
}
one() {  # <rep> <readers> <kib> <mode>
  local line load cc tx0 tx1 rx0 rx1 sl
  load=$(cut -d' ' -f1 /proc/loadavg); cc=$(pgrep -c 'rustc|cc1' || true); sl=$(S 'cut -d" " -f1 /proc/loadavg')
  read tx0 < /sys/class/net/$DEV/statistics/tx_bytes; read rx0 < /sys/class/net/$DEV/statistics/rx_bytes
  echo "== rep $1 readers $2 $4 $3" >> $ERR
  line=$(cd $PILOT && WRITER_MNT=$W READER_MNT=$R TESTS=$PLUGIN/tests/manifest_fs PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=$PLUGIN:$LMC timeout 600 $PY reuse_nfs.py $4 --kib $3 --readers $2 --rate 0 --cap 4096 --secs 5 2>>$ERR | grep '^{' | tail -1)
  read tx1 < /sys/class/net/$DEV/statistics/tx_bytes; read rx1 < /sys/class/net/$DEV/statistics/rx_bytes
  [ -n "$line" ] || line="{\"mode\": \"$4\", \"kib\": $3, \"error\": \"no result, see .err\"}"
  echo "{\"rep\": $1, \"readers\": $2, \"load1\": $load, \"srv_load1\": $sl, \"compilers\": $cc, \"tx_GB\": $(( (tx1-tx0)/100000000 ))e-1, \"rx_GB\": $(( (rx1-rx0)/100000000 ))e-1, ${line#\{}" | tee -a $OUT
}
bench() {
  : > $OUT; : > $ERR
  md5sum $PILOT/reuse_nfs.py $PILOT/site-reuse/lmcache_manifest_fs_native/*.so >> $ERR
  local modes=(segment object nolag) rep kib i m
  for rep in ${REPS:-1 2 3}; do
    for kib in 4096 256; do for i in 0 1 2; do one $rep 2 $kib ${modes[(i+rep-1)%3]}; done; done
    for kib in 4096 256; do
      if (( rep % 2 )); then set -- segment object; else set -- object segment; fi
      for m in "$@"; do one $rep 0 $kib $m; done
    done
  done
}
# up returns 3 when it refuses because something already exists: then nothing is torn down
main() { case ${1:-all} in up) up;; run) bench;; down) down;; all) up; case $? in 0) bench; down;; 3) return 1;; *) down; return 1;; esac;; *) echo "usage: $0 up|run|down|all"; exit 2;; esac; }
