# SPDX-License-Identifier: Apache-2.0
"""Background metadata load from another tenant of the same filesystem: each
thread creates a small file, writes 4 KiB, stats it and removes it, in its own
directory (a job writing checkpoints shards, logs or a dataset of small
files). Runs until killed; prints achieved ops/s every interval.

usage: mdload.py <dir> [--threads 32] [--rate 0 (ops/s per process, 0: max)]
"""

# Standard
import argparse
import os
import threading
import time


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--threads", type=int, default=32)
    ap.add_argument("--rate", type=float, default=0.0)
    ap.add_argument("--interval", type=float, default=10.0)
    a = ap.parse_args()
    data = b"x" * 4096
    count = [0]
    lock = threading.Lock()
    per_thread = a.rate / a.threads if a.rate else 0.0

    def work(t: int) -> None:
        d = os.path.join(a.dir, "t%d" % t)
        os.makedirs(d, exist_ok=True)
        i = 0
        start = time.monotonic()
        while True:
            p = os.path.join(d, "f%d" % (i % 1000))
            with open(p, "wb") as f:
                f.write(data)
            os.stat(p)
            os.unlink(p)
            i += 1
            with lock:
                count[0] += 4  # create+open, write/close, stat, unlink
            if per_thread:
                ahead = i / per_thread * 4 - (time.monotonic() - start)
                if ahead > 0:
                    time.sleep(ahead)

    for t in range(a.threads):
        threading.Thread(target=work, args=(t,), daemon=True).start()
    last, t0 = 0, time.monotonic()
    while True:
        time.sleep(a.interval)
        now = time.monotonic()
        with lock:
            c = count[0]
        print("MDLOAD ops_per_s %.0f" % ((c - last) / (now - t0)), flush=True)
        last, t0 = c, now


if __name__ == "__main__":
    main()
