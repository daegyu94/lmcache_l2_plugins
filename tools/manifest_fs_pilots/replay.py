"""Replay a trace through the real engine: segment FIFO against object_reuse.

Same model as deadtail.py (N servers, random routing, an L1 LRU each, one pool each,
20 % of the unique chunks in L2), but the pools are the Rust engine on /dev/shm. One
4 KiB object stands for a chunk, and the smallest segment is scaled with it, so a pool
has the segment count of a large one. Each server sees the others through its PeerSet,
refreshed once per request. MODE is segment, object, or hits (object, and servers tell
owners of their hits through the logs).
"""
import json, os, random, shutil, sys, tempfile, time
sys.path[:0] = [os.path.join(os.path.dirname(os.path.abspath(__file__)), "deadtail"), os.environ["TESTS"]]
from traces import CH, load
from deadtail import LRU
import diskfmt as fmt
from lmcache_l2_plugins.manifest_fs import native
from lmcache_l2_plugins.manifest_fs.native import OwnerPool, PeerSet
trace, mode, seed = sys.argv[1], sys.argv[2], int(sys.argv[3]); N = 4; rows = load(trace); lim = int(os.environ.get("ROWS", 0)); rows = rows[:lim] if lim else rows
uniq = len({x for _, c, _ in rows for x in c}); cap = int(uniq * .2) // N; root = tempfile.mkdtemp(dir="/dev/shm", prefix="replay_")
native.setup(); native.module().testing_set_constant("MIN_SEGMENT_BYTES", 256 << 10)
try:
    pools = [OwnerPool(root, f"p{i}", cap * 4096, streams=16, object_reuse=mode != "segment") for i in range(N)]
    sets = [PeerSet(root, f"p{i}", 1.0, start=False, owner=pools[i]) for i in range(N)]
    l1 = [LRU(max(16, int(uniq * .02))) for _ in range(N)]; rng = random.Random(seed); H = {}; tok = hit = stored = bad = stale = reads = refused = 0; t0 = time.time(); warm = len(rows) // 4; dst = bytearray(4096)
    def kh(c):
        if c not in H: s = "m@0@0@%064x" % c; H[c] = (fmt.key_hash(s), s)
        return H[c]
    def body(c): return c.to_bytes(8, "little") * 512
    for r, (t, ch, length) in enumerate(rows):
        e = rng.randrange(N); i = 0; own = pools[e]; ps = sets[e]; ps.tick(); far = []
        while i < len(ch) and ch[i] in l1[e]: i += 1
        j = i
        while j < len(ch):
            k = kh(ch[j])[0]; at = own.lookup(k)
            if at is None and not ps.lookup(k): break
            if at is None: far.append(k)
            if j % 64 == 0:
                why = own.read(k, at, dst, 7) if at else ps.read(k, dst, 7)
                reads += 1; stale += why is not None; bad += why is None and dst != body(ch[j])
            j += 1
        if r >= warm: tok += length; hit += j * CH
        l1[e].put(reversed(ch)); new = [c for c in ch[j:]]
        if new: s, ok = pools[e].store([(*kh(c), body(c), 7) for c in new]); stored += len(s); refused += not ok
        own.touch([kh(c)[0] for c in ch])
        if mode == "hits" and far: own.note_hits(ps, far)
    st = [p.status() for p in pools]
    print(json.dumps(dict(trace=trace, mode=mode, seed=seed, uniq=uniq, chunks_per_pool=cap, segments=cap * 4096 // pools[0].segment_bytes, token_hit=round(hit / tok, 4), objects_written=stored, refused=refused, reads=reads, stale=stale, bad=bad, peer_hits=sum(x['peer_hits'] for x in st), dropped_segments=sum(x["dropped_segments"] for x in st), reused=sum(x["reused_slots"] for x in st), used_ok=all(x["used_bytes"] <= cap * 4096 for x in st), objects=sum(x["objects"] for x in st), secs=round(time.time() - t0))), flush=True)
finally:
    [p.close() for p in sets + pools]; shutil.rmtree(root)
