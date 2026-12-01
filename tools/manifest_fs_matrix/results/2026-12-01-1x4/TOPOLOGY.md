# Topology of the 2026-12-01 runs

- Four client hosts (NVIDIA DGX Spark, GB10, aarch64, 20 cores, Linux 6.17),
  nodes n1..n4, one per host. Each node runs in its own network namespace on
  one ConnectX-7 port of its host.
- Two data servers (NVMe) and a third machine for metadata (Ceph MDS and
  monitor, the Lattice pNFS MDS with its RonDB catalogue), on the same network.
- CephFS Squid 19.2.3 (kernel client, replica 2), GlusterFS 11.1 (FUSE,
  replica 2 + arbiter), pNFS flex-files (Lattice MDS, two NFS data servers;
  `transient_state_cache = true` for the `pnfs*` directories, the default for
  the `*-lattice-recall` ones).
- Plugin: branch `manifest-fs/format-v2`; LMCache `3eaa7c0b`.
- `*-final` directories: the final plugin (background rotation); `*-newcode`:
  before it, with the load gate; `*-lp0/1-*`: load_priority off/on.
