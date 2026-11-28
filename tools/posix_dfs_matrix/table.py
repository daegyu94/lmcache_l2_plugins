# SPDX-License-Identifier: Apache-2.0
"""Print the FS x scenario table of wrong-byte counts (matrix_logs/<fs>/*.json)."""

# Standard
import glob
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
    ("s6_race_g*", "6"),
    ("s6f_fault_g*", "6f fault"),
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
    if d.get("passed") is False or d.get("takeover_wait_ok") is False:
        c = "FAIL (wrong %s)" % c
    elif d.get("fault_injected") and not any(d.get("rejects", {}).values()):
        c = "not exercised (wrong %s)" % c
    if "lease_s" in d:  # races: the lease each ran with
        c += " (lease %g s)" % d["lease_s"]
    return c


def rows() -> list[tuple[str, str]]:
    """SCEN with each race pattern expanded to the G values found on disk."""
    out = []
    for name, label in SCEN:
        if not name.endswith("*"):
            out.append((name, label))
            continue
        found = {
            os.path.basename(p)[: -len(".json")]
            for p in glob.glob(os.path.join(LOGS, "*", name + ".json"))
        }
        for n in sorted(found):
            g = n[len(name) - 1 :]
            more = " reordered" if g.endswith("_reorder") else ""
            out.append((n, "%s G=%s%s" % (label, g.removesuffix("_reorder"), more)))
    return out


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
