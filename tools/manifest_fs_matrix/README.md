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
sudo bash nfs.sh down; sudo bash gluster.sh down; sudo bash net.sh down
```

`*.sh down` unmounts, unexports, stops and disables the service and deletes
the loop image; `nfs.sh down` instead restores nfs-server to the state it had
before the first `nfs.sh up`. `ceph.sh down` purges the MicroCeph snap.
