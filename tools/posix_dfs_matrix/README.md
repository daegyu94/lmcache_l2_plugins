# posix_dfs multi-client filesystem matrix

Correctness harness used to test the `posix_dfs` L2 plugin on shared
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

## Run

```bash
python3 scen.py --fs nfs42 --counters nfs --scen probe,1,2,3,5,6,6f,7,7b,7c,ops
python3 mp.py --fs nfs42            # four real `lmcache server` processes
python3 table.py                     # FS x scenario wrong-byte table
python3 summarize.py nfs42           # per-scenario details
```

Scenarios: `probe` filesystem semantics; `1` cross-client hits (4 owners x 64
objects); `2` join and leave; `3` kill -9 mid-store, then the pool is opened
on another client and its published keys must hit right away; `5` capacity
(each pool stores 3x its capacity; usage stays under it, objects read before
are kept); `5b` ENOSPC; `6` store/drop race (a small owner pool that drops a
segment every few stores, readers read live and dropped names; `--race-s`);
`6l` the same race with the owner's payload landing 50 ms after its PUT;
`6r` the same race with the owner's data blocks written last block first.
Every race fails unless every open succeeded and some read validated; a
fault run without a single reject (`crc`, `header`, `short`, `errno`) is
reported as `not exercised`, not as passed. `7` owner partition, open on
another client, heal (the old owner's late writes must not be served); `7b`
bystander reads while an owner is partitioned; `7c` (NFS only) a second NFS
mount over one peer's pool directory is cut, so only that peer's files hang;
`7d` (NFS only) n1's registry file is bind-mounted from a second NFS mount
that is then cut, so only its registry calls hang; `ops` filesystem RPCs per
plugin operation (`--counters nfs|gluster|ceph`).
Results go to `$LMC_LOGS/<fs>/<scenario>.json`, agent logs next to them.

## Cleanup

```bash
sudo bash nfs.sh down; sudo bash gluster.sh down; sudo bash net.sh down
```

`*.sh down` unmounts, unexports, stops and disables the service and deletes
the loop image; `nfs.sh down` instead restores nfs-server to the state it had
before the first `nfs.sh up`. `ceph.sh down` purges the MicroCeph snap.
