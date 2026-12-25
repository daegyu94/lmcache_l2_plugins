# SPDX-License-Identifier: Apache-2.0
"""serde_matrix.py: what a manifest_fs load returns when the serde setting that reads differs from the one that wrote.
CPU only, local directory. `own`: one pool, server restarted with another setting. `peer`: two servers, one namespace."""
import itertools, os, sys, tempfile, time, torch
from lmcache.v1.distributed.api import MemoryLayoutDesc, ObjectKey
from lmcache.v1.distributed.config import L1ManagerConfig, L1MemoryManagerConfig
from lmcache.v1.distributed.l1_manager import DramL1Manager
from lmcache.v1.distributed.l2_adapters.serde_wrapper import SerdeL2AdapterWrapper
from lmcache.v1.distributed.serde import SerdeConfig, create_serde_processor
from lmcache_l2_plugins.manifest_fs.adapter import ManifestFsL2Adapter, ManifestFsL2AdapterConfig
N = 65536 + 100  # payload not a multiple of 4 KiB
LAY = MemoryLayoutDesc([torch.Size([N])], [torch.bfloat16])
SRC = torch.linspace(-3, 3, N).to(torch.bfloat16)
tmp = tempfile.mkdtemp(dir=os.environ.get("ROOT_DIR", "."))
for n in "AB": open(f"{tmp}/key{n}", "wb").write(n.encode() * 32)
SERDES = {
    "raw": None,
    "fp8-e4m3": SerdeConfig("fp8", {"fp8_dtype": "float8_e4m3fn"}),
    "fp8-e5m2": SerdeConfig("fp8", {"fp8_dtype": "float8_e5m2"}),
    "aes-keyA": SerdeConfig("aesgcm", {"master_key_path": f"{tmp}/keyA"}),
    "aes-keyB": SerdeConfig("aesgcm", {"master_key_path": f"{tmp}/keyB"}),
}
def wait(f, t=10):
    end = time.time() + t
    while time.time() < end:
        r = f()
        if r is not None: return r
        time.sleep(.002)
    raise SystemExit("timeout")
def server(root, pool, serde):
    m = DramL1Manager(L1ManagerConfig(memory_config=L1MemoryManagerConfig(size_in_bytes=1 << 25, use_lazy=False, align_bytes=4096)))
    a = ManifestFsL2Adapter(ManifestFsL2AdapterConfig.from_dict(dict(root=root, pool_id=pool, capacity_gb=2, refresh_ms=50, sync_log=False, **({"content_tag": serde} if os.environ.get("TAG") else {}))))
    if SERDES[serde]: a = SerdeL2AdapterWrapper(a, create_serde_processor(SERDES[serde]), m)
    a.set_backend_identity("plugin", True)
    return m, a
def buf(m, k, v):
    _, o = m.reserve_write([k], [False], LAY)[k]; o.tensor.copy_(v); return o
def store(m, a, k, o):
    t = a.submit_store_task([k], [o]); return wait(lambda: a.pop_completed_store_tasks().get(t)).is_successful()
def load(a, k, dst):
    t = a.submit_lookup_and_lock_task([k], {0: LAY})
    if not wait(lambda: a.query_lookup_and_lock_result(t)).test(0): return "miss"
    dst.tensor.zero_(); t = a.submit_load_task([k], [dst])
    if not wait(lambda: a.query_load_result(t)).test(0): return "HIT+FAIL"
    d, s = dst.tensor.float(), SRC.float()
    return "good" if (d - s).abs().nan_to_num(99).max() < .3 else "WRONG KV"
n = 0
for mode in os.environ.get("MODES", "own,peer").split(","):
    print(f"\n{mode}: rounds are load, then recompute and store again if it did not load")
    for w, r in itertools.product(SERDES, repeat=2):
        n += 1; k = ObjectKey(ObjectKey.IntHash2Bytes(n), "m", 0); root = f"{tmp}/ns{n}"; os.mkdir(root)
        mw, A = server(root, "a", w); assert store(mw, A, k, buf(mw, k, SRC))
        if mode == "own": A.close()
        mr, B = server(root, "a" if mode == "own" else "b", r)
        if mode == "peer": time.sleep(.6)
        dst = buf(mr, k, torch.zeros(N)); src2 = buf(mr, ObjectKey(b"s" * 32, "m", 0), SRC); out = []
        for _ in range(4):
            out.append(load(B, k, dst))
            if out[-1] != "good": out[-1] += "/stored" if store(mr, B, k, src2) else "/store failed"
        print(f"  {w:9} -> {r:9} {' | '.join(out)}", flush=True)
        B.close()
        if mode == "peer": A.close()
os._exit(0)
