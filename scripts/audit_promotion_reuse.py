"""Follow each published promotion until its memory replica is released or the run ends."""

import argparse
import json
import time
from collections import Counter
from pathlib import Path

from kv_ssd_sim.analysis.ledger import decode_event

FIELD = b'"event": "'
EVENTS = {
    b"promotion_task_delivered",
    b"promotion_allocated",
    b"disk_read_submit",
    b"disk_read_complete",
    b"promotion_published",
    b"promotion_failed",
    b"evict_memory",
    b"get_memory",
}


def audit(run, window, output, follow):
    source = json.loads(window.read_bytes())
    cohort = {
        r["id"]: "warmup" if i < source["warmup_source_requests"] else "measurement"
        for i, r in enumerate(source["source_requests"])
    }
    totals, groups, active, live = Counter(), {}, {}, {}
    first = first_reused = None

    def snapshot(status):
        return {
            "status": status,
            "published": totals["published"],
            "published_bytes": totals["published_bytes"],
            "lifetimes_with_a_later_get": totals["reused"],
            "subsequent_dram_gets": totals["hits"],
            "subsequent_dram_get_bytes": totals["hit_bytes"],
            "released": totals["released"],
            "resident_at_boundary": len(live),
            "by_group": groups,
            "first_published": first,
            "first_reused": first_reused,
        }

    def write(path, data):
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(data, indent=2) + "\n")
        temp.replace(path)

    path = run / "events.jsonl"
    with path.open("rb") as journal:
        while True:
            line = journal.readline()
            if not line or not line.endswith(b"\n"):
                if line:
                    journal.seek(-len(line), 1)
                if not follow or (run / "summary.json").exists():
                    if line:
                        raise ValueError("Truncated event journal")
                    break
                write(output.with_suffix(".live.json"), snapshot("live"))
                timing = run.parent / "run.time"
                if (
                    timing.is_file()
                    and timing.stat().st_size
                    and not (run / "summary.json").exists()
                ):
                    raise RuntimeError("Trial exited before a complete summary was available")
                time.sleep(30)
                continue
            start = line.index(FIELD, 0, 100) + len(FIELD)
            name = line[start : line.index(b'"', start)]
            if name not in EVENTS or (
                name.startswith(b"disk_read_") and b'"purpose": "promotion"' not in line
            ):
                continue
            r = decode_event(line)
            key, now = r["key"], r["time_ns"]
            if name == b"evict_memory":
                if key in live:
                    if live.pop(key)["target_owner"] != r["owner"]:
                        raise ValueError(f"Released the wrong promoted memory replica: {key}")
                    totals["released"] += 1
                continue
            if name == b"get_memory":
                life = live.get(key)
                if life is None:
                    continue
                if (
                    now < life["published_ns"]
                    or r["owner"] != life["target_owner"]
                    or r["group"] != life["group"]
                    or r["bytes"] != life["size"]
                ):
                    raise ValueError(f"GET does not match the promoted memory replica: {key}")
                c = groups[r["group"]]
                if not life["used"]:
                    life["used"] = True
                    totals["reused"] += 1
                    c["lifetimes_with_a_later_get"] += 1
                totals["hits"] += 1
                totals["hit_bytes"] += r["bytes"]
                c[cohort[r["request"]] + "_get_bytes"] += r["bytes"]
                if first_reused is None:
                    first_reused = {
                        **life,
                        "first_get_ns": now,
                        "first_get_request": r["request"],
                        "first_get_rank": r["rank"],
                    }
                continue
            pid = r["promotion_id"]
            if name == b"promotion_task_delivered":
                if pid in active:
                    raise ValueError("Duplicate live promotion ID")
                active[pid] = {
                    "key": key,
                    "id": pid,
                    "disk_owner": r["owner"],
                    "size": r["bytes"],
                    "group": r["group"],
                    "delivered_ns": now,
                }
                continue
            task = active[pid]
            if task["key"] != key or task["disk_owner"] != r["owner"]:
                raise ValueError("Promotion identity or disk holder changed")
            if name == b"promotion_failed":
                del active[pid]
            elif name == b"promotion_allocated":
                task["target_owner"] = r["target_owner"]
            elif name == b"disk_read_submit":
                task.update(ssd_submit_ns=now, io_id=r["io_id"], bucket_id=r["bucket_id"])
            elif name == b"disk_read_complete":
                if (task["io_id"], task["bucket_id"]) != (r["io_id"], r["bucket_id"]):
                    raise ValueError("Promotion read completion changed identity")
                task["ssd_complete_ns"] = now
            else:
                if key in live or now < task["ssd_complete_ns"]:
                    raise ValueError("Double or premature memory publication")
                del active[pid]
                task.update(published_ns=now, used=False)
                live[key] = task
                totals["published"] += 1
                totals["published_bytes"] += r["bytes"]
                groups.setdefault(r["group"], Counter())["published"] += 1
                if first is None:
                    first = dict(task)
    result = snapshot("verified")
    summary = json.loads((run / "summary.json").read_bytes())["promotion"]
    if (
        active
        or totals["released"] + len(live) != totals["published"]
        or (totals["published"], totals["published_bytes"])
        != (summary["completed"], summary["completed_bytes"])
    ):
        raise ValueError("Promotion residency ledger and native totals differ")
    write(output, result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("window", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--follow",
        action="store_true",
        help="Read new whole events until the running trial has completed",
    )
    args = parser.parse_args()
    audit(args.run, args.window, args.output, args.follow)
