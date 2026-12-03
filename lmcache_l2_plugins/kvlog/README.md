# kvlog L2 adapter

kvlog keeps LMCache KV chunks on several local NVMe SSDs. It uses each device
as a raw block device, with no filesystem and no md RAID. Each device holds an
append-only log of large segments. The adapter places chunks along their
prefix chain so that any prefix reads evenly from all devices. It evicts whole
segments without copying, and drops all ranks of a chunk together.
The engine is written in Rust (`rust/kvlog_native`, one io_uring per
device); this package is the L2 adapter shell over it.
See `docs/design/kvlog/` for the design.

Status: experimental MVP. Parts of the design are not implemented yet: parent
reinsertion, orphan-suffix cleanup, endurance budgets and tiering.

## Install

The engine is a separate wheel, `lmcache-kvlog-native`, built from source
(Rust toolchain pinned in `rust/kvlog_native/rust-toolchain.toml`):

```bash
pip install ./rust/kvlog_native
pip install "lmcache-l2-plugins[kvlog]"
```

There is no fallback: without the engine, importing the plugin fails.

## Configuration

```bash
lmcache server ... --l2-adapter '{"type": "plugin",
  "module_path": "lmcache_l2_plugins.kvlog",
  "class_name": "KvlogNativeL2Adapter",
  "adapter_params": {"pool_name": "node-a",
    "devices": ["/dev/nvme0n1", "/dev/nvme2n1"],
    "format_if_empty": false}}'
```

The adapter refuses a device that has no kvlog superblock, or a superblock
from another pool. Set `format_if_empty: true` once to format new devices.
**Formatting destroys the device contents.** Run
`python -c "from lmcache_l2_plugins.kvlog import KvlogL2AdapterConfig as C; print(C.help())"`
to list all fields.

## Device access: do not run LMCache as root

kvlog opens block devices directly. Run the LMCache server as an unprivileged
user, and grant that user read-write access to **exactly the devices in the
pool**:

- **Never include the OS or boot drive.** Check with `lsblk -o NAME,MOUNTPOINTS`
  and `findmnt`. A device with mounted filesystems, LVM, md or swap must not
  be in the list.
- Write access lets the user overwrite anything on those devices. Grant it
  only for devices whose contents can be destroyed.
- Avoid adding the user to the `disk` group: that grants every disk,
  including the OS drive.

Temporary access, reset at reboot or when udev re-applies device rules:

```bash
# ACL (needs the acl package):
sudo setfacl -m u:lmcache:rw /dev/nvme0n1 /dev/nvme2n1
# or change the owner:
sudo chown lmcache /dev/nvme0n1 /dev/nvme2n1
```

Persistent access with a udev rule, matched by serial number so that it
survives device renumbering:

```bash
# /etc/udev/rules.d/90-kvlog.rules
KERNEL=="nvme*n1", ENV{ID_SERIAL}=="<serial-of-device>", OWNER="lmcache", MODE="0600"
```

Then run `sudo udevadm control --reload && sudo udevadm trigger`. Get each
serial with `udevadm info --query=property /dev/nvmeXn1 | grep ID_SERIAL`.

Reading SMART or endurance logs (`nvme smart-log`, `nvme endurance-log`)
needs root. Grant only those subcommands through sudoers, not the whole
`nvme` command: `nvme format` and `nvme sanitize` erase devices.

## Tests

```bash
(cd rust/kvlog_native && cargo test --no-default-features)
pytest tests/kvlog
```

The tests use sparse files instead of devices and need no hardware.
`KVLOG_CRASH_DELAYS` (comma list of ms) adds crash-seed delays.
