# SPDX-License-Identifier: Apache-2.0
"""Print the per-scenario numbers of matrix_logs/<fs>/*.json as Markdown rows."""

# Standard
import json
import os
import sys

# Third Party
from settings import LOGS


def load(fs, name):
    p = os.path.join(LOGS, fs, name + ".json")
    return json.load(open(p)) if os.path.exists(p) else None


def main(fs):
    rows = []
    d = load(fs, "s1_cross")
    if d:
        rows.append(
            (
                "1 cross hits",
                "%d/768 peer ok, %d/256 own ok x4, wrong %d"
                % (d["cross_hits_ok"], d["own_hits_ok"], d["wrong"]),
            )
        )
        v = d["visibility_lookup_s"]
        rows.append(
            (
                "8 visibility (PUT to lookup hit)",
                "n=%d p50 %.3f p99 %.3f max %.3f s"
                % (v["n"], v["p50"], v["p99"], v["max"]),
            )
        )
    d = load(fs, "s2_joinleave")
    if d:
        rows.append(
            (
                "2 join/leave",
                "joiner sees %s; others see joiner %s; left pool %s; rejoin %s; "
                "store right after clean restart %s, after G %s; wrong %d"
                % (
                    d["join_sees_existing"]["counts"],
                    {k: v["counts"] for k, v in d["others_see_joiner"].items()},
                    d["read_left_pool"],
                    d["rejoin"].get("recovered"),
                    d.get("store_right_after_clean_restart"),
                    d.get("store_after_G"),
                    d["wrong"],
                ),
            )
        )
    d = load(fs, "s3_kill9")
    if d:
        rows.append(
            (
                "3 kill -9",
                "published %d; orphan reads %s; open on another client %.2f s, "
                "own reads right after it %s, epoch %s "
                "recovered %s; after takeover %s owner %s; first store %.1f s after open; wrong %d"  # noqa: E501
                % (
                    d["published_before_kill"],
                    d["orphan_reads"],
                    d["takeover_open_call_s"],
                    d["own_reads_right_after_open"],
                    d["takeover"].get("epoch"),
                    d["takeover"].get("recovered"),
                    d["after_takeover"],
                    d["owner_reads"],
                    d["first_store_after_open_s"] or -1,
                    d["wrong"],
                ),
            )
        )
    d = load(fs, "s5_capacity")
    if d:
        f = d["fill"]["1"]
        rows.append(
            (
                "5 capacity",
                "pool 1 stored %d, used %d of %d, dropped segments %d, copied "
                "forward %d, hot reads own %s peer %s; usage ok %s; wrong %d"
                % (
                    f["stored"],
                    f["used_bytes"],
                    d["capacity_bytes"],
                    f["dropped_segments"],
                    f["copied_forward"],
                    f["hot_reads"],
                    d["peer_hot_reads"]["1"],
                    d["usage_ok"],
                    d["wrong"],
                ),
            )
        )
    d = load(fs, "s5b_enospc")
    if d:
        rows.append(
            (
                "5b ENOSPC",
                "stored %d, failed %d, errors %s, fenced %s, reads %s"
                % (
                    d["stored"],
                    d["failed_batches"],
                    d["errors"][:2],
                    d["status"].get("fenced"),
                    d["reads"],
                ),
            )
        )
    for name in sorted(os.listdir(os.path.join(LOGS, fs))):
        if name.startswith(("s6_race", "s6l_", "s6r_")) and name.endswith(".json"):
            d = json.load(open(os.path.join(LOGS, fs, name)))
            label = {"s6_race": "6 race", "s6l_late_data": "6l late data"}.get(
                name[: -len(".json")], "6r reordered writes"
            )
            if "validated_reads" not in d:  # the race never ran (an open failed)
                failed = {
                    i: o for i, o in d.get("opens", {}).items() if not o.get("ok")
                }
                rows.append((label, "not run: opens failed %s" % failed))
                continue
            rows.append(
                (
                    label,
                    "validated %d, rejects %s, wrong %d, misses %s, owner stored %d "
                    "deleted %d, turnovers %.0f"
                    % (
                        d["validated_reads"],
                        d.get("rejects", "not recorded"),
                        d["wrong"],
                        {k: v for k, v in d["total"].items() if k != "ok"},
                        d["owner"]["stored"],
                        d["owner"]["deleted"],
                        d["capacity_turnovers"],
                    ),
                )
            )
    d = load(fs, "s7_partition")
    if d:
        rows.append(
            (
                "7 partition",
                "open elsewhere after %.1f s (epoch %s), zombie loop %s, "
                "zombie published %d, readers %s, new owner %s, wrong %d"
                % (
                    d["takeover_open_after_cut_s"],
                    d["takeover"].get("epoch"),
                    {
                        k: d["zombie_loop"].get(k)
                        for k in ("stored", "failed", "errors")
                    },
                    len(d["zombie_published"]),
                    d["sweep"],
                    d["new_owner_reads"],
                    d["wrong"],
                ),
            )
        )
    d = load(fs, "ops")
    if d:
        rows.append(
            (
                "ops",
                "; ".join("%s %s" % (k, v["per_unit"]) for k, v in d["ops"].items()),
            )
        )
    d = load(fs, "mp")
    if d:
        rows.append(
            (
                "MP servers",
                "cross %d/%d ok, after kill-9 restart %d/%d ok, wrong %d"
                % (
                    d.get("cross_ok", 0),
                    d.get("cross_total", 0),
                    d.get("after_restart_ok", 0),
                    len(d.get("after_restart", {})),
                    d.get("wrong", -1),
                ),
            )
        )
    for k, v in rows:
        print("| %s | %s |" % (k, v))


if __name__ == "__main__":
    main(sys.argv[1])
