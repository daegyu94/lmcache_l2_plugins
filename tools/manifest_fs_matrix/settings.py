# SPDX-License-Identifier: Apache-2.0
"""Paths for the Python drivers: environment first, then local.env, then defaults (as env.sh)."""  # noqa: E501

# Standard
import os
import shlex
import socket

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

# Multi-node: host of node i is HOSTS[i-1] ("" or this host = local); see local.env.example.
HOSTS = get("LMC_NODE_HOSTS", "").split()
NODE_IP = get("LMC_NODE_IP", "10.77.0.%d")
SERVER_IP = get("LMC_SERVER_IP", "10.77.0.254")
# gluster CLI of the volume's server (e.g. "ssh gluster-server sudo gluster").
GLUSTER = shlex.split(get("LMC_GLUSTER_CMD", "sudo gluster"))


def on(node: int, argv: list) -> list:
    """argv to run on node's host: unchanged if local, else through ssh."""
    h = HOSTS[node - 1] if HOSTS else ""
    if not h or h == socket.gethostname():
        return argv
    return ["ssh", "-T", "-o", "BatchMode=yes", h, shlex.join(argv)]
