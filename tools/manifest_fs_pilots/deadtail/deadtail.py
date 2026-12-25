"""Dead tails under manifest_fs segment FIFO. A model, not a measurement.

One unit = one 256-token chunk. N servers, random routing, an L1 LRU each, one
pool each; a request takes its L1 prefix, continues in L2 (own pool, then
peers), recomputes the rest and stores it in the own pool (keys the own pool
already has are skipped, as OwnerPool.store does).

Pools: segments of `seg` chunks, `k` open at once, objects round-robin over
them (pool.rs place()), oldest segment dropped when a new one does not fit.
  lru      object LRU, own loads and end_session touches refresh
  fifo     the plugin; k = open_segments
  batch    fifo, but one store batch goes to one open segment
  cf       fifo + copy-forward of keys whose load hit this pool's server
  cft      fifo + copy-forward of keys touched by end_session (submit_touch,
           L1 hits included; the storing request's own touch counts too)
  cft2     cft, but only touches by a request after the storing one count
  anc      fifo + copy-forward of keys that a touch list shows to be ahead of a
           younger object of this pool (one in a segment opened after theirs
           closed): a prefix is kept while something still hangs off it
--wipe: every server's L1 is emptied at 3/8, 5/8 and 7/8 of the trace (a
restart of the fleet); wipe_hit = token hit rate over the next --after requests.
Dead = in a pool, but some earlier chunk of its prefix is in no pool
(dead_l1: and in no server's L1). blocked = prompt tokens recomputed although
the chunk is in some pool, because an earlier chunk of the prompt is missing.
"""
import argparse, json, random
from collections import OrderedDict
from traces import CH, load


class LRU:
    def __init__(s, cap): s.cap, s.d = cap, OrderedDict()
    def __contains__(s, k): return k in s.d
    def touch(s, k): s.d.move_to_end(k)
    hit = touch
    def put(s, ks):
        for k in ks:
            s.d[k] = 1
            s.d.move_to_end(k)
            if len(s.d) > s.cap: s.d.popitem(last=False)
    def keys(s): return s.d.keys()


class Seg:
    def __init__(s, cap, seg, k, mode):
        assert mode in ("fifo", "batch", "cf", "cft", "cft2", "anc")
        s.nseg, s.seg, s.mode = cap // seg, seg, mode
        assert s.nseg >= k + 2, (s.nseg, k)
        s.segs, s.where, s.hot = OrderedDict(), {}, set()
        s.open, s.rr, s.n, s.writes, s.stored, s.closed = [None] * k, 0, 0, 0, 0, {}
    def __contains__(s, k): return k in s.where
    def hit(s, k):
        if s.mode in ("cf", "cft", "cft2"): s.hot.add(k)
    def _place(s, k):
        i = s.rr % len(s.open)
        o = s.open[i]
        again = []
        if o is None or len(s.segs[o]) >= s.seg:
            s.open[i] = None
            if o is not None: s.closed[o] = s.n
            while len(s.segs) >= s.nseg:
                v = next(x for x in s.segs if x not in s.open)
                for q in s.segs.pop(v):
                    if s.where.get(q) == v:
                        del s.where[q]
                        if q in s.hot: again.append(q)
                        s.hot.discard(q)
            s.n += 1
            s.open[i] = o = s.n
            s.segs[o] = []
        s.segs[o].append(k)
        s.where[k] = o
        s.writes += 1
        if s.mode != "batch": s.rr += 1
        return again
    def put(s, ks):
        for k in ks:
            if k in s.where: continue
            s.stored += 1
            todo = [k]
            while todo:
                q = todo.pop(0)
                if q not in s.where: todo += s._place(q)
        if s.mode == "batch": s.rr += 1
    def session(s, ch, new):
        """end_session touch of a request's keys `ch` (prefix order); `new`: stored by it."""
        if s.mode == "cft": s.hot.update(c for c in ch if c in s.where)
        elif s.mode == "cft2": s.hot.update(c for c in ch if c in s.where and c not in new)
        elif s.mode == "anc":
            top = 0
            for c in reversed(ch):
                g = s.where.get(c)
                if g is None: continue
                if top > s.closed.get(g, 1 << 60): s.hot.add(c)
                top = max(top, g)
    def keys(s): return s.where.keys()


def run(rows, n, cap, l1cap, seg, k, mode, seed=1, samples=40, wipe=False, after=500):
    rng = random.Random(seed)
    l1 = [LRU(l1cap) for _ in range(n)]
    pools = [LRU(cap // n) if mode == "lru" else Seg(cap // n, seg, k, mode) for _ in range(n)]
    parent = {}
    tok = l2 = l1t = blocked = 0
    dead = deadl1 = tot = 0
    wipes, wt, wh, left = {len(rows) * x // 8 for x in (3, 5, 7)} if wipe else set(), 0, 0, 0
    warm, every = len(rows) // 4, max(1, 3 * len(rows) // 4 // samples)
    for r, (t, ch, length) in enumerate(rows):
        for a, b in zip([None] + ch, ch): parent.setdefault(b, a)
        e = rng.randrange(n)
        if r in wipes: l1, left = [LRU(l1cap) for _ in range(n)], after
        i = 0
        while i < len(ch) and ch[i] in l1[e]: i += 1
        j = i
        while j < len(ch):
            if ch[j] in pools[e]: pools[e].hit(ch[j])
            elif not any(ch[j] in p for p in pools): break
            j += 1
        if left: wt += length; wh += j * CH; left -= 1
        if r >= warm:
            tok += length; l1t += i * CH; l2 += (j - i) * CH
            blocked += CH * sum(1 for c in ch[j:] if any(c in p for p in pools))
        l1[e].put(reversed(ch))   # earlier chunks most recent, as LMCache touches
        new = {c for c in ch[j:] if c not in pools[e]}
        pools[e].put(ch[j:])
        if mode == "lru":
            for c in reversed(ch):
                if c in pools[e]: pools[e].touch(c)
        else: pools[e].session(ch, new)
        if not wipe and r >= warm and r % every == 0:
            inl2 = set().union(*(p.keys() for p in pools))
            inl1 = set().union(*(x.d.keys() for x in l1))
            for which, base in ((0, inl2), (1, inl2 | inl1)):
                memo = {None: True}
                for c in inl2:
                    path, x = [], c
                    while x not in memo:
                        path.append(x)
                        if x not in base: memo[x] = False; break
                        x = parent[x]
                    v = memo[x]
                    for y in path: memo[y] = v and y in base
                d = sum(1 for p in pools for c in p.keys() if not memo[c])
                if which: deadl1 += d
                else: dead += d
            tot += sum(len(p.keys()) for p in pools)
    out = dict(hit=round((l1t + l2) / tok, 4), l2_hit=round(l2 / tok, 4), blocked=round(blocked / tok, 4),
               **(dict(wipe_hit=round(wh / wt, 4)) if wipe else dict(dead=round(dead / tot, 4), dead_l1=round(deadl1 / tot, 4))))
    if mode != "lru":
        out["wa"] = round(sum(p.writes for p in pools) / max(1, sum(p.stored for p in pools)), 3)
    return out


def selfcheck():
    # Two open segments of 2 chunks: 0,2 -> s1, 1,3 -> s2; dropping s1 leaves 1 and 3 dead.
    p = Seg(8, 2, 2, "fifo"); p.put([0, 1, 2, 3]); assert p.where == {0: 1, 1: 2, 2: 1, 3: 2}
    p.put([4, 5, 6, 7]); p.put([8]); assert 0 not in p and 2 not in p and 1 in p and 3 in p


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--trace", required=True); ap.add_argument("--n", type=int, default=4)
    ap.add_argument("--fracs", default="0.1,0.2,0.4"); ap.add_argument("--seg", type=int, default=32)
    ap.add_argument("--l1frac", type=float, default=0.02); ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--pol", default="lru:1,fifo:1,fifo:16,batch:16,cf:16,cft:16")
    ap.add_argument("--wipe", action="store_true"); ap.add_argument("--after", type=int, default=500)
    a = ap.parse_args()
    selfcheck()
    rows = load(a.trace)
    uniq = len({x for _, c, _ in rows for x in c})
    for f in map(float, a.fracs.split(",")):
        for pol in a.pol.split(","):
            m, k = pol.split(":")
            cap = int(uniq * f)
            if m != "lru" and cap // a.n // a.seg < int(k) + 2:
                print(json.dumps(dict(trace=a.trace, frac=f, pol=pol, skipped=cap // a.n // a.seg))); continue
            print(json.dumps(dict(trace=a.trace, uniq=uniq, n=a.n, seg=a.seg, seed=a.seed, frac=f, pol=pol,
                  nseg=cap // a.n // a.seg, **run(rows, a.n, cap, max(16, int(uniq * a.l1frac)), a.seg, int(k), m, a.seed, wipe=a.wipe, after=a.after))), flush=True)
