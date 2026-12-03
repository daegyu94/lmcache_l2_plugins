# SPDX-License-Identifier: Apache-2.0
"""Crash writer for ``test_crash_seeds.py``: run a workload, then SIGKILL itself.

Usage: ``crash_writer.py ENGINE SPEC_JSON``. The spec names the device
paths, the config, the keys, the scenario, and the kill point: the kill
fires ``delay_ms`` after the operation is started (or, for
``record``/``tombstone``, right after it is acknowledged; for
``release_settled``, once the reclaimer is idle).

Every step is appended to the journal with ``os.write`` so it survives the
kill: ``store_submitted`` before a store is queued, ``stored`` once it is
acknowledged.
"""

# Standard
import json
import os
import signal
import sys
import threading
import time

# Third Party
from engines import RustEngine, payload, settle  # the script's own directory


def die() -> None:
    os.kill(os.getpid(), signal.SIGKILL)


class Journal:
    def __init__(self, path: str) -> None:
        self.fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    def __call__(self, kind: str, **kw) -> None:
        os.write(self.fd, (json.dumps({"kind": kind, **kw}) + "\n").encode())


def store_all(eng, items, version, log, tag, per_call=16) -> None:
    for i in range(0, len(items), per_call):
        part = items[i : i + per_call]
        keys = [k for k, _ in part]
        log("store_submitted", keys=keys, version=version)
        r = eng.store(keys, [payload(k, version, n) for k, n in part])
        log(tag, keys=keys, version=version, ok=r >= 0)


def main() -> None:
    spec_path = sys.argv[2]  # argv[1] names the engine (always rust)
    spec = json.loads(open(spec_path).read())
    log = Journal(spec["journal"])
    scenario = spec["scenario"]
    delay = spec.get("delay_ms", 0) / 1000
    eng = RustEngine(spec["config"])
    log("open")
    store_all(eng, spec["base"], 1, log, "stored")

    if scenario in ("store", "record", "pieces"):
        batch = spec["batch"]
        keys = [k for k, _ in batch]
        log("store_submitted", keys=keys, version=1)
        tid = eng.submit_store(keys, [payload(k, 1, n) for k, n in batch])
        if scenario in ("store", "pieces"):
            time.sleep(delay)
            die()
        r = eng.wait_store(tid)
        log("stored", keys=keys, version=1, ok=r >= 0)
        die()
    elif scenario in ("delete", "tombstone"):
        doomed = spec["delete"]
        log("delete_started", keys=doomed)
        if scenario == "delete":
            threading.Thread(target=eng.delete, args=(doomed,), daemon=True).start()
            time.sleep(delay)
            die()
        eng.delete(doomed)
        log("deleted", keys=doomed)
        again = spec["restore"]
        store_all(eng, again, 2, log, "stored")
        die()
    elif scenario.startswith("release"):
        low = spec["config"]["reclaim_low_watermark"]
        for k, n in spec["pressure"]:
            log("store_submitted", keys=[k], version=1)
            r = eng.store([k], [payload(k, 1, n)])
            log("stored", keys=[k], version=1, ok=r >= 0)
            # Stop storing once reclaim is triggered, so the image keeps a
            # free segment and its reopen does not reclaim. Delay seeds
            # count from here.
            if any(d["free_fraction"] < low for d in eng.status()["devices"]):
                if scenario == "release_settled":
                    settle(eng)  # the gang drops and their tombstones are done
                time.sleep(delay)
                die()
        raise SystemExit("pressure never triggered reclaim")
    elif scenario == "clean":
        threading.Thread(target=eng.close, daemon=True).start()
        time.sleep(delay)
        die()
    raise SystemExit(f"unknown scenario {scenario}")


if __name__ == "__main__":
    main()
