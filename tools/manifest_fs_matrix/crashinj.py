# SPDX-License-Identifier: Apache-2.0
"""Repeated kill -9 of a manifest_fs owner during stores, with verification.

One pool (n1) on node 1; readers on nodes 2-4 follow it (agent.py, peers
only). Per iteration: the owner restarts (new process, same pool), the driver
verifies, the owner stores continuously (store_loop, rate-limited) and is
killed with SIGKILL at a random time. Nodes 2 and 3 read acknowledged names
all along (through the kill and the restart); node 4 measures catch-up.

Verified after each restart:
- every key the restarted index serves (this iteration's, plus a sample of
  older ones) loads the bytes stored (0 wrong);
- every acknowledged store (its name is in the side file only after store()
  returned) is still served; with sync_log on, a lost one is a violation,
  with it off a loss means its PUT had not synced;
- readers never get wrong bytes (wrong/guard counts, as scen.py).
Reported: restart time (kill -> open returned), the open's own time, reader
catch-up for the old keys and for the first store after the restart.

usage: crashinj.py --fs NAME [--iters 30] [--size-kb 256] [--rate-hz 50]
"""

# Standard
import argparse
import json
import os
import random
import threading
import time

# Third Party
import scen
from settings import SIDE
from scen import Run, root, wrong


def acked(pool: str = "n1") -> dict:
    """name -> size of every acknowledged store (a torn last line is skipped)."""
    out = {}
    try:
        with open(os.path.join(SIDE, pool + ".names")) as f:
            for ln in f:
                p = ln.split()
                if len(p) == 3 and ln.endswith("\n"):
                    out[p[0]] = int(p[1])
    except FileNotFoundError:
        pass
    return out


def add(tot: dict, c: dict) -> None:
    for k, v in c.items():
        tot[k] = tot.get(k, 0) + v


def wait_all(ag, names: list, sizes: list, timeout: float) -> tuple:
    """Seconds until ``ag`` (peer reader) loads every name, and the counts."""
    t0 = time.time()
    tot: dict = {}
    while True:
        c = ag.call("read", names=names, sizes=sizes)["counts"]
        add(tot, {k: v for k, v in c.items() if k.endswith(("wrong", "guard"))})
        if c.get("peer_ok", 0) == len(names) or time.time() - t0 > timeout:
            return (round(time.time() - t0, 3) if c.get("peer_ok", 0) == len(names) else None), c, tot
        time.sleep(0.02)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fs", required=True)
    ap.add_argument("--iters", type=int, default=30)
    ap.add_argument("--size-kb", type=int, default=256)
    ap.add_argument("--batch", type=int, default=4)
    ap.add_argument("--threads", type=int, default=2)
    ap.add_argument("--rate-hz", type=float, default=50.0, help="store batches per thread per second")
    ap.add_argument("--min-s", type=float, default=0.5, help="kill after U(min-s, max-s) of stores")
    ap.add_argument("--max-s", type=float, default=4.0)
    ap.add_argument("--cap-mb", type=int, default=32768)
    ap.add_argument("--refresh-ms", type=int, default=100)
    ap.add_argument("--no-sync", action="store_true", help="sync_log off")
    ap.add_argument("--sample-old", type=int, default=200)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--keep", action="store_true", help="keep the namespace directory")
    a = ap.parse_args()
    scen.ARGS = argparse.Namespace(fs=a.fs)
    size, rng = a.size_kb * 1024, random.Random(a.seed)
    r = Run("crashinj")
    readers = {i: r.agent(i) for i in (2, 3, 4)}
    for i, ag in readers.items():
        ag.call("open", root=root(i, r.ns), pool_id="r%d" % i, own=False, refresh_ms=a.refresh_ms)
    bg = {i: {} for i in (2, 3)}
    stop = threading.Event()

    def background(i: int) -> None:  # reads through every kill and restart
        rr = random.Random(i)
        while not stop.is_set():
            names = list(acked().items())[-2000:]
            if not names:
                time.sleep(0.05)
                continue
            pick = rr.sample(names, min(16, len(names)))
            c = readers[i].call("read", names=[n for n, _ in pick], sizes=[s for _, s in pick])
            add(bg[i], c.get("counts", {"driver_" + str(c.get("exc")): 1}))

    ts = [threading.Thread(target=background, args=(i,), daemon=True) for i in bg]
    for t in ts:
        t.start()
    its, t_kill, seen = [], None, set()
    try:
        for k in range(a.iters + 1):  # the last restart only verifies
            it: dict = {"iter": k}
            owner = r.agent(1, "_it%d" % k)
            res = owner.call("open", root=root(1, r.ns), pool_id="n1", capacity_mb=a.cap_mb,
                             peers=False, retry_s=120, sync_log=not a.no_sync)
            t_open = time.time()
            if "ok" not in res:
                raise RuntimeError("owner open failed: %s" % res)
            it.update(open_s=round(res["waited_s"], 3), recovered=res["recovered"],
                      restart_s=round(t_open - t_kill, 3) if t_kill else None)
            if k:
                ack = acked()
                live = dict(owner.call("live_names")["live"])
                new = [n for n in ack if n not in seen]
                lost = [n for n in ack if n not in live]
                it["acked_total"], it["acked_this_iter"] = len(ack), len(new)
                it["lost_acked"] = len(lost)
                it["lost_examples"] = lost[:5]
                # served keys: this iteration's (acked or not), plus a sample of older ones
                mine = [n for n in live if n.startswith("it%d:" % (k - 1))]
                old = [n for n in live if n in seen]
                chk = mine + rng.sample(old, min(a.sample_old, len(old)))
                c = owner.call("read", names=chk, sizes=[live[n] for n in chk])["counts"]
                it["served_checked"], it["served_counts"] = len(chk), c
                it["unacked_served"] = sum(1 for n in mine if n not in ack)
                # catch-up of reader n4: this iteration's acknowledged keys
                sz = [ack[n] for n in new]
                it["catchup_old_s"], it["catchup_old_counts"], _ = wait_all(readers[4], new, sz, 60)
                seen.update(ack)
            if k == a.iters:
                its.append(it)
                print("CI", json.dumps(it), flush=True)
                break
            # catch-up of the restarted owner's first store (its new log)
            probe = "it%d:probe" % k
            st = owner.call("store", names=[probe], sizes=[size])
            it["probe_stored"] = st["stored"]
            it["catchup_new_s"], _, _ = wait_all(readers[4], [probe], [size], 60)
            owner.call("store_loop", tag="w", prefix="it%d:k" % k, size=size, batch=a.batch,
                       threads=a.threads, rate_hz=a.rate_hz)
            time.sleep(rng.uniform(a.min_s, a.max_s))
            owner.kill9()
            t_kill = time.time()
            owner.p.wait(30)
            r.agents.remove(owner)
            its.append(it)
            print("CI", json.dumps(it), flush=True)
    finally:
        stop.set()
        for t in ts:
            t.join(60)
        # final pass: every acknowledged store, read by a peer
        ack = acked()
        names = list(ack)
        fin: dict = {}
        for s in range(0, len(names), 500):
            add(fin, readers[4].call("read", names=names[s:s + 500], sizes=[ack[n] for n in names[s:s + 500]])["counts"])
        served = [it for it in its if "served_counts" in it]
        rs = sorted(it["restart_s"] for it in its if it.get("restart_s") is not None)
        cu = sorted(it["catchup_old_s"] for it in served if it.get("catchup_old_s") is not None)
        cn = sorted(it["catchup_new_s"] for it in its if it.get("catchup_new_s") is not None)
        summ = {
            "iters_done": len(served),
            "sync_log": not a.no_sync,
            "acked": len(ack),
            "acked_gib": round(sum(ack.values()) / (1 << 30), 2),
            "evict_possible": sum(ack.values()) > 0.8 * a.cap_mb * (1 << 20),
            "wrong_owner": sum(wrong(it["served_counts"]) for it in served),
            "wrong_readers_bg": sum(wrong(c) for c in bg.values()),
            "wrong_reader_final": wrong(fin),
            "lost_acked": sum(it["lost_acked"] for it in served),
            "reads_bg": {i: c for i, c in bg.items()},
            "final_read": fin,
            "unacked_served": sum(it.get("unacked_served", 0) for it in served),
            "restart_s": {"p50": rs[len(rs) // 2], "max": rs[-1]} if rs else None,
            "catchup_old_s": {"p50": cu[len(cu) // 2], "max": cu[-1], "never": len(served) - len(cu)} if served else None,
            "catchup_new_s": {"p50": cn[len(cn) // 2], "max": cn[-1]} if cn else None,
        }
        r.out.update(iterations=its, summary=summ, wrong=summ["wrong_owner"] + summ["wrong_readers_bg"]
                     + summ["wrong_reader_final"])
        r.finish()
        print("CI_SUMMARY", json.dumps(summ), flush=True)
        if not a.keep:
            import subprocess

            subprocess.run(["rm", "-rf", root(1, r.ns)])


if __name__ == "__main__":
    main()
