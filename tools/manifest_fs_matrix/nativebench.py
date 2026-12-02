# SPDX-License-Identifier: Apache-2.0
"""Local store/load micro-benchmark of the Python and Rust manifest_fs adapters.

Drives both through LMCache's L2 adapter interface (submit_store_task /
submit_load_task with L1 memory objects) on a local directory and prints
GiB/s and process CPU s/GiB per phase. Single node, no peers.

    python tools/manifest_fs_matrix/nativebench.py --root /local/dir
"""

# Standard
import argparse
import mmap
import os
import resource
import select
import shutil
import time

# Third Party
from lmcache.v1.distributed.api import ObjectKey
from lmcache.v1.distributed.internal_api import L1MemoryDesc
from lmcache.v1.memory_management import (
    MemoryFormat,
    MemoryObjMetadata,
    TensorMemoryObj,
)
from lmcache.v1.platform import consume_fd
import torch

# First Party
from lmcache_l2_plugins.manifest_fs import (
    ManifestFsL2Adapter,
    ManifestFsL2AdapterConfig,
    ManifestFsNativeL2Adapter,
)

GiB = 1 << 30


def cpu_s() -> float:
    r = resource.getrusage(resource.RUSAGE_SELF)
    return r.ru_utime + r.ru_stime


def make_objs(tensor: torch.Tensor, count: int, size: int, offset: int) -> list:
    shape = torch.Size([size // 2])
    objs = []
    for i in range(count):
        start = offset + i * size
        raw = tensor[start : start + size].view(torch.float16)
        meta = MemoryObjMetadata(
            shape=shape,
            dtype=torch.float16,
            address=start,
            phy_size=size,
            fmt=MemoryFormat.KV_2LTD,
            ref_count=1,
            shapes=[shape],
            dtypes=[torch.float16],
        )
        objs.append(TensorMemoryObj(raw, meta, parent_allocator=None))
    return objs


def key(i: int) -> ObjectKey:
    return ObjectKey(
        chunk_hash=ObjectKey.IntHash2Bytes(i), model_name="bench", kv_rank=0
    )


def drive(adapter, op: str, batches: list, slots: list, inflight: int) -> int:
    """Run every batch with at most ``inflight`` tasks out; return hits."""
    submit = getattr(adapter, f"submit_{op}_task")
    fd = adapter.get_store_event_fd() if op == "store" else adapter.get_load_event_fd()
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    free, running, todo, hits = list(range(inflight)), {}, list(batches), 0
    while todo or running:
        while todo and free:
            slot = free.pop()
            running[submit(todo.pop(0), slots[slot])] = slot
        poll.poll(1000)
        try:
            consume_fd(fd)
        except BlockingIOError:
            pass
        if op == "store":
            for tid, res in adapter.pop_completed_store_tasks().items():
                assert res.is_successful()
                hits += len(slots[running[tid]])
                free.append(running.pop(tid))
        else:
            for tid in list(running):
                bitmap = adapter.query_load_result(tid)
                if bitmap is not None:
                    hits += sum(bitmap.test(i) for i in range(len(slots[0])))
                    free.append(running.pop(tid))
    return hits


def run(cls, args, tensor, src, dst) -> dict:
    shutil.rmtree(args.root, ignore_errors=True)
    os.makedirs(args.root)
    cfg = ManifestFsL2AdapterConfig(
        root=args.root,
        pool_id="bench",
        capacity_gb=args.capacity_gb,
        num_workers=args.workers,
        io_threads=args.io_threads,
        open_segments=args.workers,
    )
    desc = L1MemoryDesc(ptr=tensor.data_ptr(), size=tensor.nbytes, align_bytes=4096)
    adapter = cls(cfg, desc)
    n = args.batches * args.batch
    batches = [
        [key(b * args.batch + i) for i in range(args.batch)]
        for b in range(args.batches)
    ]
    gib = n * args.size / GiB
    out = {}
    try:
        for op, slots in (("store", src), ("load", dst)):
            t0, c0 = time.perf_counter(), cpu_s()
            hits = drive(adapter, op, batches, slots, args.inflight)
            wall, cpu = time.perf_counter() - t0, cpu_s() - c0
            assert hits == n, (op, hits, n)
            out[op] = (gib / wall, cpu / gib)
        status = adapter.report_status()
        out["copies"] = {
            k: status[k] for k in ("unaligned_objects", "bounce_bytes") if k in status
        }
        # Every source slot holds the same bytes, so each loaded slot equals
        # slot 0 whichever batch it held.
        for d in dst:
            for s, o in zip(src[0], d, strict=True):
                # Byte compare: random bytes include float16 NaNs.
                assert torch.equal(
                    s.tensor.view(torch.uint8), o.tensor.view(torch.uint8)
                )
    finally:
        adapter.close()
        shutil.rmtree(args.root, ignore_errors=True)
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", required=True)
    p.add_argument("--size", type=int, default=4 << 20)
    p.add_argument("--batch", type=int, default=32)
    p.add_argument("--batches", type=int, default=32)
    p.add_argument("--inflight", type=int, default=4)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--io-threads", type=int, default=4)
    p.add_argument("--capacity-gb", type=float, default=16)
    p.add_argument("--repeat", type=int, default=2)
    p.add_argument("--impl", choices=["python", "rust", "both"], default="both")
    args = p.parse_args()

    per = args.inflight * args.batch
    mm = mmap.mmap(-1, 2 * per * args.size)
    tensor = torch.frombuffer(mm, dtype=torch.uint8)
    slot = args.batch * args.size
    tensor[:slot].random_(0, 256)
    for s in range(1, args.inflight):
        tensor[s * slot : (s + 1) * slot] = tensor[:slot]
    src = [
        make_objs(tensor, args.batch, args.size, s * args.batch * args.size)
        for s in range(args.inflight)
    ]
    dst = [
        make_objs(tensor, args.batch, args.size, (per + s * args.batch) * args.size)
        for s in range(args.inflight)
    ]
    impls = {"python": ManifestFsL2Adapter, "rust": ManifestFsNativeL2Adapter}
    names = list(impls) if args.impl == "both" else [args.impl]
    print(
        f"objects {args.size >> 10} KiB, batch {args.batch}, "
        f"{args.batches} batches, {args.inflight} in flight, "
        f"workers {args.workers}, io_threads {args.io_threads}"
    )
    for r in range(args.repeat):
        for name in names:
            out = run(impls[name], args, tensor, src, dst)
            print(
                f"run {r} {name:6s} "
                f"store {out['store'][0]:6.2f} GiB/s {out['store'][1]:5.3f} CPU s/GiB  "
                f"load {out['load'][0]:6.2f} GiB/s {out['load'][1]:5.3f} CPU s/GiB  "
                f"{out['copies']}",
                flush=True,
            )


if __name__ == "__main__":
    main()
