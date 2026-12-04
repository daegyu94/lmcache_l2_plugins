# SPDX-License-Identifier: Apache-2.0
"""agent.py with the pool and peers replaced by the Rust manifest_fs connector.

The driver protocol, buffers, content checks and FS probes are agent.py's.
Keys are passed by name (the connector hashes them), so fmt.key_hash is the
identity here. Miss reasons come from the connector's miss counters.
"""

# Standard
import os
import select
import threading
import time
import types

# Third Party
import agent as base

# First Party
from lmcache_l2_plugins.manifest_fs import format as mfmt
from lmcache_l2_plugins.manifest_fs._native import Connector

base.fmt = types.SimpleNamespace(
    key_hash=lambda name: name,
    round_up=mfmt.round_up,
    aligned_buffer=mfmt.aligned_buffer,
)
FP = base.FP


class _Done:
    def __init__(self) -> None:
        self.cv = threading.Condition()
        self.res: dict = {}


class RustNode(base.Node):
    client = None

    def open(
        self,
        root,
        pool_id,
        capacity_mb=64,
        refresh_ms=100,
        own=True,
        peers=True,
        retry_s=0.0,
        manual_tick=False,
        streams=1,
        late_data=False,
    ):
        if not own or not peers or manual_tick or late_data:
            return {"error": "unsupported", "msg": "Rust agent: own+peers only"}
        os.makedirs(root, exist_ok=True)
        t0 = time.time()
        busy = 0
        while True:
            try:
                self.client = Connector(
                    root,
                    pool_id,
                    capacity_mb << 20,
                    refresh_ms,
                    streams,
                    4,
                    16,
                    20,
                    True,
                    True,
                )
                break
            except Exception as err:  # noqa: BLE001
                is_busy = "owned" in str(err)
                if is_busy and time.time() - t0 < retry_s:
                    busy += 1
                    time.sleep(0.5)
                    continue
                return {
                    "error": "PoolBusyError" if is_busy else type(err).__name__,
                    "msg": str(err),
                    "busy": busy,
                    "waited_s": time.time() - t0,
                }
        self.pool_id = pool_id
        self.done = _Done()
        self.stop = threading.Event()
        self.disp = threading.Thread(target=self._dispatch, daemon=True)
        self.disp.start()
        recovered = len(self.client.initial_keys())
        # agent.py's race_owner reads self.pool.status(); poll/race_reader use
        # self.peers.lookup(name).
        self.pool = types.SimpleNamespace(status=self.client.report_status)
        self.peers = types.SimpleNamespace(
            lookup=lambda name: self._call(self.client.submit_batch_exists([name]))[1][
                0
            ]
        )
        st = self.client.report_status()
        return {
            "ok": True,
            "busy": busy,
            "waited_s": time.time() - t0,
            "epoch": st["epoch"],
            "recovered": recovered,
        }

    def _dispatch(self):
        p = select.poll()
        p.register(self.client.event_fd(), select.POLLIN)
        while not self.stop.is_set():
            if not p.poll(200):
                continue
            rows, _ = self.client.drain_completions_with_key_events()
            with self.done.cv:
                for fid, ok, err, res in rows:
                    self.done.res[fid] = (ok, list(res or []), err)
                self.done.cv.notify_all()

    def _call(self, fid, timeout=300.0):
        with self.done.cv:
            if not self.done.cv.wait_for(lambda: fid in self.done.res, timeout):
                raise TimeoutError("completion %d" % fid)
            return self.done.res.pop(fid)

    def close(self):
        self.stop_loops()
        if self.client is not None:
            self.stop.set()
            self.disp.join(5)
            self.client.close()
        self.client = self.pool = self.peers = None
        return {"ok": True}

    def status(self):
        out = dict(self.client.report_status()) if self.client else {}
        if self.client:
            rows = self.client.list_keys()
            out["live"] = len(rows)
            out["usage"] = sum(s for _, s, _ in rows)
        return out

    def _store_batch(self, names, sizes):
        bufs = []
        for name, n in zip(names, sizes, strict=True):
            b = base.Buf(n)
            b.view[:] = base.content(name, n)
            bufs.append(b)
        try:
            ok, res, err = self._call(
                self.client.submit_batch_set_with_fingerprints(
                    list(names), [b.view for b in bufs], [FP] * len(names)
                )
            )
        except Exception as e:  # noqa: BLE001
            return [], False, "%s: %s" % (type(e).__name__, e)
        stored = [i for i, w in enumerate(res) if w]
        t = time.time()
        with open(os.path.join(base.SIDE, self.pool_id + ".names"), "a") as f:
            for i in stored:
                f.write("%s %d %.6f\n" % (names[i], sizes[i], t))
        return [names[i] for i in stored], ok, (err or None) if not ok else None

    def delete(self, names):
        _, res, _ = self._call(self.client.submit_batch_delete(list(names)))
        return {"deleted": sum(res)}

    def _read_one(self, name, n):
        own = getattr(self, "_own", None)
        if own is None or time.time() - own[0] > 0.05:
            own = (time.time(), {r[0] for r in self.side_names(self.pool_id)})
            self._own = own
        src = "own" if name in own[1] else "peer"
        b = base.Buf(n)
        before = dict(self.client.report_status()["misses"])
        _, res, _ = self._call(
            self.client.submit_batch_get_with_fingerprints([name], [b.view], [FP])
        )
        if not (res and res[0]):
            after = self.client.report_status()["misses"]
            grew = [k for k, v in after.items() if v > before.get(k, 0)]
            return (grew[0] if grew else "absent"), src
        if not b.guard_ok():
            return "guard", src
        return ("ok" if bytes(b.view) == base.content(name, n) else "wrong"), src

    def tick(self, n=1):
        return {"error": "unsupported"}


if __name__ == "__main__":
    base.Node = RustNode
    base.main()
