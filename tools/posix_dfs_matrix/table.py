# SPDX-License-Identifier: Apache-2.0
"""Print the FS x scenario table of wrong-byte counts (matrix_logs/<fs>/*.json)."""

# Standard
import json
import os

# Third Party
from settings import LOGS

FS = ["nfs42", "nfs42_nconnect4", "nfs41", "pnfs_ff", "gluster", "cephfs"]
SCEN = [
    ("probe", "probe"),
    ("s1_cross", "1"),
    ("s2_joinleave", "2"),
    ("s3_kill9", "3"),
    ("s5_capacity", "5"),
    ("s5b_enospc", "5b"),
    ("s6_race_g0.1", "6 G=0.1"),
    ("s6_race_g1.0", "6 G=1"),
    ("s6f_fault_g0.01", "6f fault G=0.01"),
    ("s6f_fault_g0.01_reorder", "6f fault G=0.01 reordered"),
    ("s7_partition", "7"),
    ("s7b_partition_bystander", "7b"),
    ("s7c_blocked_peer_path", "7c"),
    ("mp", "MP"),
    ("ops", "ops"),
]


def cell(path: str) -> str:
    if not os.path.exists(path):
        return "-"
    d = json.load(open(path))
    if d.get("driver_exc"):
        return "harness error"
    w = d.get("wrong")
    return "ok" if w is None else str(w)


def main() -> None:
    print("| scenario | " + " | ".join(FS) + " |")
    print("|---" * (len(FS) + 1) + "|")
    for name, label in SCEN:
        row = []
        for fs in FS:
            c = cell(os.path.join(LOGS, fs, name + ".json"))
            old = os.path.join(LOGS, fs, "before_fix", name + ".json")
            if os.path.exists(old):
                c = "%s (before fix: %s)" % (c, cell(old))
            row.append(c)
        print("| %s | %s |" % (label, " | ".join(row)))


if __name__ == "__main__":
    main()
