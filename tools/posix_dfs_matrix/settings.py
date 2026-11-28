# SPDX-License-Identifier: Apache-2.0
"""Paths for the Python drivers: environment first, then local.env, then defaults (as env.sh)."""  # noqa: E501

# Standard
import os

HERE = os.path.dirname(os.path.abspath(__file__))


def _local() -> dict:
    out = {}
    path = os.path.join(HERE, "local.env")
    if os.path.exists(path):
        for line in open(path):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                out[k.strip()] = v.strip().strip('"')
    return out


_LOCAL = _local()


def get(name: str, default: str) -> str:
    return os.environ.get(name) or _LOCAL.get(name) or default


WORK = get("LMC_WORK", os.path.join(HERE, "work"))
LOGS = get("LMC_LOGS", os.path.join(WORK, "logs"))
SRV = get("LMC_SRV", "/srv/lmcmatrix")
MNT = get("LMC_MNT", "/mnt/lmcdfs")
PY = get("LMC_PY", "python3")
SIDE = get("LMC_SIDE", "/dev/shm/lmcmatrix")
