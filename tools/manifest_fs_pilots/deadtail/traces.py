"""Load the four traces as (t_s, chunk_ids, input_len) rows of 256-token chunks.

Chunk keys are hash chains over the trace's block ids up to the chunk's end, so
equal ids at different prefixes never collide (Bailian traceA is not fully
prefix-chained). Mooncake blocks are 512 tokens (2 chunks per id), Bailian 16
(16 ids per chunk). Only full chunks are cached, as in LMCache. Chain keys are
mapped to dense ints and the result is pickled next to this file.
"""
import json
import os
import pickle
import sys

CH = 256
DATA = os.environ["TRACE_DATA"]  # mooncake_fast25/ and bailian/, as published
TRACES = {
    "toolagent": (f"{DATA}/mooncake_fast25/toolagent_trace.jsonl", 512),
    "conversation": (f"{DATA}/mooncake_fast25/conversation_trace.jsonl", 512),
    "traceA": (f"{DATA}/bailian/qwen_traceA_blksz_16.jsonl", 16),
    "coder": (f"{DATA}/bailian/qwen_coder_blksz_16.jsonl", 16),
}
CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cache")


def spread(ts: list[float]) -> list[float]:
    """Spread each run of equal timestamps evenly over the gap to the next one
    (Mooncake timestamps are quantised to ~3 s; same rule as llmd_trace)."""
    out, i = [], 0
    while i < len(ts):
        j = i
        while j < len(ts) and ts[j] == ts[i]:
            j += 1
        gap = (ts[j] - ts[i]) if j < len(ts) else 1.0
        out.extend(ts[i] + gap * k / (j - i) for k in range(j - i))
        i = j
    return out


def chunk_chain(hash_ids: list[int], length: int, blk: int) -> list[tuple]:
    """Chained identity of every full 256-token chunk."""
    labs, h = [], 0
    if blk == 512:
        for i in range(min(length // CH, 2 * len(hash_ids))):
            h = hash((h, hash_ids[i // 2], i % 2))
            labs.append(h)
    else:
        per = CH // blk
        for i in range(min(length // CH, len(hash_ids) // per)):
            for b in hash_ids[per * i : per * i + per]:
                h = hash((h, b))
            labs.append(h)
    return labs


def load(name: str) -> list[tuple]:
    os.makedirs(CACHE, exist_ok=True)
    p = os.path.join(CACHE, f"{name}.pkl")
    if os.path.exists(p):
        with open(p, "rb") as f:
            return pickle.load(f)
    path, blk = TRACES[name]
    with open(path) as f:
        recs = [json.loads(line) for line in f]
    scale = 1000.0 if blk == 512 else 1.0  # Mooncake ms, Bailian s
    ts = spread([r["timestamp"] / scale for r in recs])
    ids: dict = {}
    rows = []
    for r, t in zip(recs, ts):
        labs = chunk_chain(r["hash_ids"], r["input_length"], blk)
        rows.append((t, [ids.setdefault(x, len(ids)) for x in labs], r["input_length"]))
    rows.sort(key=lambda x: x[0])
    with open(p, "wb") as f:
        pickle.dump(rows, f)
    return rows


def stats(name: str) -> dict:
    rows = load(name)
    refs = sum(len(c) for _, c, _ in rows)
    uniq = len({x for _, c, _ in rows for x in c})
    toks = sum(n for _, _, n in rows)
    return {"trace": name, "requests": len(rows), "span_s": round(rows[-1][0] - rows[0][0]),
            "prompt_tokens": toks, "chunk_refs": refs, "unique_chunks": uniq,
            "reuse_bound_tok": round((refs - uniq) * CH / toks, 4)}


if __name__ == "__main__":
    assert chunk_chain([1, 2], 1024, 512) != chunk_chain([3, 2], 1024, 512)
    assert chunk_chain([1, 2], 1024, 512)[0] == chunk_chain([1, 9], 1024, 512)[0]
    assert len(chunk_chain(list(range(40)), 700, 16)) == 2
    for n in sys.argv[1:] or TRACES:
        print(json.dumps(stats(n)))
