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
sudo bash lockcheck.sh lockcheck.jsonl   # lock reach of owners mounted with nolock, local_lock, vers=3
```

Scenarios: `probe` filesystem semantics; `1` cross-client hits (4 owners x 64
objects); `2` join and leave; `3` kill -9 mid-store and takeover
(`takeover_wait_ok` needs the new owner recovering right after its open and
waiting lease/2 + 0.1 G + 1 s); `5` capacity;
`5b` ENOSPC; `6` reuse race (small owner pool, readers read live and deleted
names; `--race-g`, `--race-s`; each race runs with `lease_s` =
min(`--lease`, 50 G), as the pool refuses `lease_s / 60 >= 0.9 G`, and fails
unless every open succeeded, some read validated and the owner never fenced); `6f` fault-injected reuse race: G undersized
(`--fault-g`, default 0.05 s; at 0.01 s the 0.5 s lease fenced the owner) and the readers' freshness check bypassed with a
frozen BOOTTIME clock, run once with the filesystem's write order and once with
the owner's data blocks written last first, so only header and CRC checks
remain (results list `rejects` by reason: crc, header, generation, short,
freshness; a run with no reject at all is reported as `not exercised`, not as
passed); `7` owner partition, takeover, heal; `7b`
bystander reads while an owner is partitioned; `7c` (NFS only) a second NFS
mount over one peer's pool directory is cut, so only that peer's files hang;
`7d` (NFS only) n1's registry file is bind-mounted from a second NFS mount
that is then cut, so only its registry calls hang; `ops` filesystem RPCs per plugin operation (`--counters nfs|gluster|ceph`).
Results go to `$LMC_LOGS/<fs>/<scenario>.json`, agent logs next to them.

## Cleanup

```bash
sudo bash nfs.sh down; sudo bash gluster.sh down; sudo bash net.sh down
```

`*.sh down` unmounts, unexports, stops and disables the service and deletes
the loop image; `nfs.sh down` instead restores nfs-server to the state it had
before the first `nfs.sh up`. `ceph.sh down` purges the MicroCeph snap.
