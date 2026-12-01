# SPDX-License-Identifier: Apache-2.0
"""Raw O_DIRECT read throughput: N objects of S bytes laid out in K segment
files (round-robin, back to back, aligned) vs one file per object, read with
T threads. No checks, no LMCache: separates the filesystem's handling of the
layouts from the adapters' code paths.

usage: rawread.py <dir> [--n 64] [--size-mb 4] [--threads 32] [--rounds 5]
                  [--segs 1,4,16]
"""

# Standard
from concurrent.futures import ThreadPoolExecutor
import argparse
import mmap
import os
import time


def buf(n: int) -> mmap.mmap:
    return mmap.mmap(-1, n)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--n", type=int, default=64)
    ap.add_argument("--size-mb", type=int, default=4)
    ap.add_argument("--threads", type=int, default=32)
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--segs", default="1,4,16")
    a = ap.parse_args()
    size = a.size_mb << 20
    os.makedirs(a.dir, exist_ok=True)
    data = buf(size)
    data[:] = os.urandom(size)
    flags = os.O_RDWR | os.O_CREAT | os.O_DIRECT
    bufs = [buf(size) for _ in range(a.threads)]

    def run(name: str, fn) -> None:
        with ThreadPoolExecutor(a.threads) as ex:
            list(ex.map(fn, range(a.n)))  # warm fds and caps
            t = time.perf_counter()
            for _ in range(a.rounds):
                list(ex.map(fn, range(a.n)))
            dt = time.perf_counter() - t
        gib = a.rounds * a.n * size / dt / (1 << 30)
        print("%-10s %.2f GiB/s" % (name, gib), flush=True)

    for k in [int(x) for x in a.segs.split(",")]:
        fds = []
        for s in range(k):
            fd = os.open(os.path.join(a.dir, "seg%d_%d" % (k, s)), flags, 0o644)
            for j in range(s, a.n, k):
                os.pwritev(fd, [data], (j // k) * size)
            os.close(fd)
            p = os.path.join(a.dir, "seg%d_%d" % (k, s))
            fds.append(os.open(p, os.O_RDONLY | os.O_DIRECT))

        def one_seg(i: int, fds=fds, k=k) -> None:
            assert os.preadv(fds[i % k], [bufs[i % a.threads]], (i // k) * size) == size

        run("segs=%d" % k, one_seg)
        for fd in fds:
            os.close(fd)

    files = []
    for i in range(a.n):
        p = os.path.join(a.dir, "obj%04d" % i)
        f = os.open(p, flags, 0o644)
        os.pwritev(f, [data], 0)
        os.close(f)
        files.append(os.open(p, os.O_RDONLY | os.O_DIRECT))

    def one_file(i: int) -> None:
        assert os.preadv(files[i], [bufs[i % a.threads]], 0) == size

    run("files", one_file)
    for f in files:
        os.close(f)


if __name__ == "__main__":
    main()
