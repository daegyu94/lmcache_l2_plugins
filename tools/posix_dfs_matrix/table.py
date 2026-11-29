# SPDX-License-Identifier: Apache-2.0
"""Print the FS x scenario table of wrong-byte counts (matrix_logs/<fs>/*.json)."""

# Standard
import json
import os

# Third Party
from settings import LOGS

FS = ["nfs42", "gluster", "cephfs", "lustre"]
SCEN = [
    ("probe", "probe"),
    ("s1_cross", "1"),
    ("s2_joinleave", "2"),
    ("s3_kill9", "3"),
    ("s5_capacity", "5"),
    ("s5b_enospc", "5b"),
    ("s6_race", "6"),
    ("s6l_late_data", "6l late data"),
    ("s6r_reordered", "6r reordered"),
    ("s7_partition", "7"),
    ("s7b_partition_bystander", "7b"),
    ("s7c_blocked_peer_path", "7c"),
    ("s7d_blocked_registry", "7d"),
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
    c = "ok" if w is None else str(w)
    if d.get("passed") is False:
        c = "FAIL (wrong %s)" % c
    elif (d.get("late_data") or d.get("reordered_writes")) and not any(
        d.get("rejects", {}).values()
    ):
        c = "not exercised (wrong %s)" % c
    return c


def rows() -> list[tuple[str, str]]:
    """The scenarios in table order."""
    return list(SCEN)


def main() -> None:
    print("| scenario | " + " | ".join(FS) + " |")
    print("|---" * (len(FS) + 1) + "|")
    for name, label in rows():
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
