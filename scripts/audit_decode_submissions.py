"""Count SSD object submissions directly from a replay's raw journal by source and cache type."""

import argparse
import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OPS = {"disk_read_submit": "read", "disk_write_submit": "write"}
EVENTS = {b"disk_read_submit", b"disk_write_submit", b"measurement_anchor"}
EVENT_FIELD = b'"event": "'


def count_submissions(window_path, run):
    window = json.loads(window_path.read_bytes())
    launch = json.loads((run / "launch.json").read_bytes())
    if [row["sha256"] for row in launch["compiled_inputs"]] != [window["input_sha256"]]:
        raise ValueError("The window and run refer to different inputs")
    source = {
        row["id"]: "warmup" if i < window["warmup_source_requests"] else "measurement"
        for i, row in enumerate(window["source_requests"])
    }
    plan = json.loads((ROOT / "configs/kimi-k3-b300-step2/resolved.json").read_bytes())
    kinds = {"MLAAttentionSpec": "MLA", "MambaSpec": "KDA"}
    groups = {g["group"]: kinds[g["spec"]] for g in plan["groups"]}
    by_source = {"warmup": Counter(), "measurement": Counter()}
    after_anchor = Counter()
    previous_tick = Counter()
    previous_ns = anchor_ns = None
    with (run / "events.jsonl").open("rb") as stream:
        for line in stream:
            # The native journal writes time_ns and event first. Skip unrelated event
            # bodies without decoding their long redacted object keys and metadata.
            field = line.find(EVENT_FIELD)
            if field < 0:
                raise ValueError("Missing event field in the native journal")
            start = field + len(EVENT_FIELD)
            if line[start : line.index(b'"', start)] not in EVENTS:
                continue
            row = json.loads(line)
            now = row["time_ns"]
            if now != previous_ns:
                if previous_ns is not None and now < previous_ns:
                    raise ValueError("Nonmonotonic SSD or measurement timestamp")
                previous_tick.clear()
                previous_ns = now
            if row["event"] == "measurement_anchor":
                if row["request"] != window["anchor"] or anchor_ns is not None:
                    raise ValueError("Unexpected measurement anchor in the raw event journal")
                anchor_ns = now
                after_anchor.update(previous_tick)
                continue
            key = (groups[row["group"]], OPS[row["event"]])
            size = row["bytes"]
            if row.get("purpose") in ("promotion", "promotion_reoffload"):
                if row["request"] is not None:
                    raise ValueError("Background I/O carries a foreground request")
                by_source.setdefault("background", Counter())[key] += size
            else:
                by_source[source[row["request"]]][key] += size
            if anchor_ns is None:
                previous_tick[key] += size
            else:
                after_anchor[key] += size
    if anchor_ns is None:
        raise ValueError("Missing measurement anchor")

    def summary(counts):
        by_type = {kind: {op: counts[kind, op] for op in OPS.values()} for kind in kinds.values()}
        return {
            "bytes": {op: sum(v[op] for v in by_type.values()) for op in OPS.values()},
            "by_type": by_type,
        }

    return {
        "input_sha256": window["input_sha256"],
        "anchor_ns": anchor_ns,
        "source_request": {name: summary(c) for name, c in by_source.items()},
        "target_after_anchor": summary(after_anchor),
        "full": summary(sum(by_source.values(), Counter())),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("window", type=Path)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    print(json.dumps(count_submissions(args.window, args.run), indent=2))
