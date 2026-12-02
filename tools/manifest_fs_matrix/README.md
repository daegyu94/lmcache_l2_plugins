# manifest_fs multi-client filesystem matrix

Correctness harness used to test the `manifest_fs` L2 plugin on shared
filesystems. Four network namespaces on one host act as four clients of one
filesystem server (knfsd, a one-brick GlusterFS volume or a MicroCeph CephFS);
one plugin process runs per client. Every accepted read is compared byte for
byte with content derived from the object name, and destination buffers carry
guard pages, so `wrong` counts any accepted read with wrong bytes. It measures
correctness and RPC counts, not throughput: everything runs on one host.

Not part of the plugin and not run in CI; needs root (the scripts call
`sudo`) and changes host state (netns, bridge `lmcbr0` on 10.77.0.0/24,
exports, loop images, mounts). Run it on a disposable host or VM.

## Setup

```bash
cp local.env.example local.env      # then edit: Python, PYTHONPATH, paths
sudo bash net.sh up                 # netns lmcn1..4, bridge lmcbr0
sudo bash nfs.sh up                 # knfsd export of a 4 GiB XFS loop image
sudo bash nfs.sh mount 4.2          # one NFS client per netns at $LMC_MNT/n<i>
```

`gluster.sh up|mount` and `ceph.sh up|mount` do the same for GlusterFS and
CephFS (`ceph.sh install <snapdir>` installs MicroCeph from downloaded snaps;
hold refreshes with `snap refresh --hold microceph`). `nfs.sh up` sets the
knfsd lease to 30 s and grace to 15 s before nfsd starts; `nfs.sh down`
stops nfsd if it was stopped before and restores the prior values (if nfsd
keeps running, they persist until it is stopped and reset). Pass `--lease` to
`scen.py` to match an already running server.

### pNFS with Lattice (as on the cluster)

knfsd's own pNFS (`pnfs.sh`) is a test-grade flex files server. `lattice.sh`
runs the cluster's layout instead: the Lattice MDS
(https://github.com/PEAK-AIO/pnfs-lattice) with a RonDB catalogue and
`transient_state_cache`, two knfsd data servers (`ds0`, `ds1` under
`nfs.sh`'s export), NFSv4.2 clients. The MDS and RonDB run in netns
`lmcmds` (10.77.0.253), as the host's knfsd owns port 2049.

Nothing is installed system-wide. Build once (Ubuntu 24.04, aarch64 or
x86_64; RonDB names its arm build `arm64_v8`):

```bash
mkdir -p ~/pnfs-lab/sysroot && cd ~/pnfs-lab
apt-get download libntirpc-dev libntirpc4.3t64 liblmdb-dev liblmdb0
for d in *.deb; do dpkg -x $d sysroot; done
curl -LO https://repo.hops.works/master/rondb-26.02.4-linux-glibc2.28-$(uname -m | sed s/aarch64/arm64_v8/).tar.gz
t=$(ls rondb-26.02.4-*.tar.gz); tar xzf $t && ln -s $PWD/${t%.tar.gz} rondb
git clone https://github.com/PEAK-AIO/pnfs-lattice && cd pnfs-lattice
git apply <this dir>/lattice-nfs-fh-type.patch
SR=~/pnfs-lab/sysroot/usr
cmake -S . -B build-rondb -DCMAKE_BUILD_TYPE=Release -DENABLE_RONDB=ON \
  -DRonDB_ROOT=$HOME/pnfs-lab/rondb -DCMAKE_PREFIX_PATH=$SR \
  -DCMAKE_LIBRARY_PATH=$SR/lib/$(uname -m)-linux-gnu -DCMAKE_INCLUDE_PATH=$SR/include
cmake --build build-rondb -j
```

The repo serves the RonDB tarball (about 740 MB) at about 100 KB/s per
connection; parallel range requests (`curl -r`) are much faster. The patch
lets the MDS capture data server file handles: the Linux NFS client reports
a handle's length in 32-bit words as its type (9 here, 14 on the cluster's
Ubuntu data servers), which Lattice rejects. Then set `LMC_LATTICE_BIN`,
`LMC_RONDB` and `LMC_LATTICE_LIBS` in `local.env` (see the example) and:

```bash
sudo bash nfs.sh up                 # the data servers
sudo bash lattice.sh up             # RonDB, the MDS (log in $LMC_WORK/lattice)
sudo bash lattice.sh mount          # prints the number of flex files mounts (4)
python3 scen.py --fs lattice --scen probe,1,2,3,5,6,7,7b --lease 90
```

RonDB otherwise sizes itself to almost all host memory (an uncapped ndbmtd
reached 94 GiB and was OOM-killed): `lattice.sh` sets its memory explicitly
(about 3 GiB) and runs it in a 4 GiB cgroup. The MDS lease is 90 s, hence
`--lease 90`. Data goes to the data servers directly: the host's
`/proc/net/rpc/nfsd` NFSv3 WRITE count grows with client writes while the
MDS's `write` op count (`ip netns exec lmcmds curl localhost:9090/metrics`)
stays 0. `lattice.sh down` deletes the catalogue and the data server files.

## Run

```bash
python3 scen.py --fs nfs42 --counters nfs --scen probe,1,2,3,5,6,6l,7,7b,7c,ops
python3 mp.py --fs nfs42            # four real `lmcache server` processes
python3 table.py                     # FS x scenario wrong-byte table
python3 summarize.py nfs42           # per-scenario details
```

Scenarios: `probe` filesystem semantics; `1` cross-client hits (4 owners x 64
objects); `2` join and leave; `3` kill -9 mid-store, then the pool is opened
on another client and its published keys must hit right away; `5` capacity
(each pool stores 3x its capacity, then half of it in one batch; usage,
also of the segment files, stays under it and the newest objects hit);
`5b` ENOSPC (some stores fail, the published objects still hit); `6` store/drop race (a small owner pool that drops a
segment every few stores, readers read live and dropped names; `--race-s`);
`6l` the same race with the owner's payload landing 50 ms after its PUT.
Every race fails unless every open succeeded and some read validated; a
fault run without a single reject (`crc`, `header`, `short`, `errno`) is
reported as `not exercised`, not as passed. `7` owner partition, open on
another client, heal (the old owner's late writes must not be served); `7b`
bystander reads while an owner is partitioned; `7c` (NFS only) a second NFS
mount over one peer's pool directory is cut, so only that peer's files hang;
`ops` filesystem RPCs per
plugin operation (`--counters nfs|gluster|ceph`).
Results go to `$LMC_LOGS/<fs>/<scenario>.json`, agent logs next to them.

To run the same scenarios on the Rust connector, use a checkout where
`lmcache_l2_plugins.manifest_fs._native` is built, and select its agent and
adapter (use a separate `--fs` name, so the logs do not mix):

```bash
LMC_AGENT=rust_agent.py python3 scen.py --fs nfs42-rust --scen probe,1,2,3,5,5b,6,7,7b
LMC_ADAPTER=ManifestFsNativeL2Adapter python3 mp.py --fs nfs42-rust
```

`rust_agent.py` drives the Rust connector through the same agent protocol.
It cannot open a reader-only or owner-only pool, tick peers by hand or delay
payloads, so `6l`, `7c` and `ops` are Python only.

## Cleanup

```bash
sudo bash lattice.sh down; sudo bash nfs.sh down; sudo bash gluster.sh down; sudo bash net.sh down
```

`*.sh down` unmounts, unexports, stops and disables the service and deletes
the loop image; `nfs.sh down` instead restores nfs-server to the state it had
before the first `nfs.sh up`. `ceph.sh down` purges the MicroCeph snap.
