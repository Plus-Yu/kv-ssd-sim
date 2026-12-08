"""Verify a warm Decode-save pair and attribute SSD submissions to the source requests."""

import argparse
import gzip
import hashlib
import json
from collections import Counter
from pathlib import Path

from compare_volume_replay import audit_run


def read(path):
    return json.loads(path.read_bytes())


def measurement_window(window_path):
    window = read(window_path)
    source = window["source_requests"]
    warm = window["warmup_source_requests"]
    anchor = window["anchor"]
    if not 0 < warm < len(source) or source[warm]["id"] != anchor:
        raise ValueError("Invalid source measurement boundary")
    cohorts = {r["id"]: "warmup" if i < warm else "measurement" for i, r in enumerate(source)}
    if len(cohorts) != len(source):
        raise ValueError("Repeated source request identity")
    return window, cohorts


def audit_case(window, cohorts, folder, *, enabled):
    """Verify a closed native case, including all source requests and the complete SSD ledger."""
    source = window["source_requests"]
    anchor = window["anchor"]
    launch = read(folder / "launch.json")
    scheduler = launch["scheduler"].copy()
    if (
        scheduler.pop("save_decode_cache") != enabled
        or scheduler.pop("prefix_cache_retention_interval") != (1536 if enabled else 0)
        or scheduler["max_num_seqs"] != 8
        or scheduler["max_num_batched_tokens"] != 4096
        or launch["profile"] != "reference-context"
        or launch["num_blocks"] != 2781
        or launch["max_model_len"] != 1048576
        or launch["store"]["clients"] != 8
        or launch["store"]["segment_bytes"] != 128_000_000_000
    ):
        raise ValueError(f"Native scheduler, capacity or Decode policy differs in {folder}")
    volume = launch["logical_volume"]
    if (
        volume["fifo_queues"] != 1
        or volume["kv_quota_bytes"] != 24_000_000_000_000
        or volume["effective_write_bytes_s"] != 20_000_000_000
        or volume["effective_read_bytes_s"] != 27_200_000_000
        or volume["service_scenario"] != "4x"
    ):
        raise ValueError(f"Unexpected logical SSD in {folder}")
    if [i["sha256"] for i in launch["compiled_inputs"]] != [window["input_sha256"]]:
        raise ValueError(f"Compiled input digest differs in {folder}")
    settings = dict(launch, scheduler=scheduler)
    requests = {r["id"]: r for r in read(folder / "requests.json")}
    if requests.keys() != cohorts.keys():
        raise ValueError(f"Different completed request identities in {folder}")
    for r in source:
        m = requests[r["id"]]
        if (m["prompt_tokens"], m["output_tokens"], m["prompt_sha256"]) != (
            r["input_tokens"],
            r["output_tokens"],
            r["prompt_sha256"],
        ):
            raise ValueError(f"Changed request tokens for {m['id']}")
        due = round(r["root_arrival_ms"] * 1e6)
        for parent, marker, delay in r["dependencies"]:
            stamp = requests[parent]["arrival_ns" if marker == "start" else "finished_ns"]
            due = max(due, stamp + round(delay * 1e6))
        if m["arrival_ns"] != due or not due <= m["admitted_ns"] <= m["finished_ns"]:
            raise ValueError(f"Invalid target dependency clock for {m['id']}")
    audited = audit_run(folder)[0]
    if audited["anchor"]["request"] != anchor or (
        audited["anchor"]["time_ns"] != requests[anchor]["admitted_ns"]
    ):
        raise ValueError(f"Measurement began at a different admission in {folder}")
    by_source = {name: Counter(read=0, write=0) for name in ("warmup", "measurement")}
    with gzip.open(folder / "ssd-demand.jsonl.gz", "rt") as stream:
        for line in stream:
            row = json.loads(line)
            if row.get("purpose") in ("promotion", "promotion_reoffload"):
                if row["request"] is not None:
                    raise ValueError("Background I/O attributed to a foreground request")
                by_source.setdefault("background", Counter(read=0, write=0))[row["op"]] += row[
                    "bytes"
                ]
            else:
                by_source[cohorts[row["request"]]][row["op"]] += row["bytes"]
    for op in ("read", "write"):
        if (
            sum(group[op] for group in by_source.values())
            != (audited["scopes"]["full"][op + "_bytes"])
        ):
            raise ValueError("Source cohort and full SSD byte totals differ")
    return {"settings": settings, "metrics": dict(audited, source_request_bytes=by_source)}


def assemble_pair(window, cohorts, off, on):
    """Compare the settings of two audited cases and report identical measurement boundaries."""
    if off["settings"] != on["settings"]:
        raise ValueError("The paired launches differ beyond the Decode save policy")
    return {
        "verified": True,
        "requests": len(cohorts),
        "warmup_source_requests": window["warmup_source_requests"],
        "measurement_source_requests": len(cohorts) - window["warmup_source_requests"],
        "anchor": window["anchor"],
        "input_sha256": window["input_sha256"],
        "ordered_ids_sha256": hashlib.sha256(
            "".join(k + "\n" for k in cohorts).encode()
        ).hexdigest(),
        "runs": {"off": off["metrics"], "on": on["metrics"]},
    }


def compare(window_path, off, on, *, wait_for_run=None):
    window, cohorts = measurement_window(window_path)
    cases = []
    for enabled, folder in ((False, off), (True, on)):
        if wait_for_run is not None:
            wait_for_run(folder)
        cases.append(audit_case(window, cohorts, folder, enabled=enabled))
    return assemble_pair(window, cohorts, *cases)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("window", type=Path)
    parser.add_argument("off", type=Path)
    parser.add_argument("on", type=Path)
    args = parser.parse_args()
    print(json.dumps(compare(args.window, args.off, args.on), indent=2))
