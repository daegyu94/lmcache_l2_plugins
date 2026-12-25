# manifest_fs pilots, 2026-12-25

One client host and one storage host (knfsd on tmpfs, NFS 4.2 over TCP). Runs are short and single: use them for
direction, not as benchmark results. The numbers come from the engine of the branch this one is based on,
except `before` in `poll_nudge.out`.

| Script | Question | Output |
|---|---|---|
| `inplace.py` | Can slots be reused in place under running readers without pins or leases? Not part of the engine | `results/inplace*.out` |
| `lease.py` | Is a read lease enough when the reader's path stalls? The lease service is ideal (in process, no cost). Not part of the engine | `results/lease.out` |
| `coord.py` | What do six ways of protecting a reader cost when slots are overwritten in place? | `results/coord.out` |
| `reuse_nfs.py` | `object_reuse` in the engine against segment drops: throughput, rejected loads, wrong bytes. `reuse_dfs/2node_*.sh` runs it on NFS, GlusterFS and CephFS with the servers on a second host | `reuse_dfs/2node_*.out` |
| `replay.py` | Token hit rate of four public traces through the engine: segment drops, `object_reuse`, and with peers' hits. `TRACE_DATA` holds the traces | `results/replay.out` |
| `poll_scale.py` | Small reads one server issues to follow N pools | `results/poll_*.out` |
| `cut.py` | Do loads and stores return when the server stops answering? Needs `sudo iptables` | `results/cut.out` |
| `serde_matrix.py` | What happens when the serde or key changes? `TAG=1` sets `content_tag` | `results/nfs_*.out` |

`WRITER_MNT` and `READER_MNT` are two mounts of the export (`nosharecache`); `NFS_SERVER` is the address `cut.py` blocks.
`READER_SERVER` is the address `lease.py` blocks: mount the reader through a second address of the server.
`TESTS` is `tests/manifest_fs` of the branch `manifest-fs/object-reuse`, which `reuse_nfs.py` and `replay.py` need.
Files under `reuse_dfs` take the server from `SRV_SSH` and `SRV_IP` (NFS also `SUBNET`).
