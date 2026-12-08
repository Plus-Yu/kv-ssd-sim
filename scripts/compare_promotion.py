"""Compare the sealed On-Evict control with the same workload under native promotion."""

import argparse
import hashlib
import json
from pathlib import Path

from audit_offload_policy import TIERS, audit, read, require
from compare_decode_pair import audit_case, measurement_window


def launch_pair(control, run):
    off = read(control / "launch-on-evict.json")
    on = read(run / "launch.json")
    before, after = off.pop("native_master"), on.pop("native_master")
    builds = {
        k: [before.pop(k), after.pop(k)]
        for k in ("driver_source_sha256", "builder_sha256", "executable_sha256")
    }
    require(before == after, "Linked Mooncake, native sources or toolchain changed")
    off_source, on_source = off.pop("source_sha256"), on.pop("source_sha256")
    for manifest in (off, on):
        manifest["compiled_inputs"] = [x["sha256"] for x in manifest["compiled_inputs"]]
    policy = on.pop("promotion_policy")
    require(
        policy["admission_threshold"] == 2
        and policy["max_per_heartbeat"] == 1
        and policy["queue_limit"] == 50000
        and policy["allocator_random_seed"] == 0
        and policy["copy_mib_s_per_target"] == on["store"]["memory_mib_s"],
        "Unexpected promotion parameters",
    )
    require(
        on["store"].pop("promotion_on_hit") is True
        and on["store"].pop("promotion_admission_threshold") == 2
        and on["store"].pop("promotion_copy_mib_s") is None,
        "Unexpected Store settings",
    )
    require(
        off["offload_policy"].pop("promotion_on_hit") is False
        and on["offload_policy"].pop("promotion_on_hit") is True,
        "Expected OFF/ON",
    )
    require(
        on["offload_policy"]["offload_on_evict"] and on["scheduler"]["save_decode_cache"],
        "Expected On-Evict and Decode save",
    )
    boundaries = [case["clock"].pop("final_boundary") for case in (off, on)]
    require(
        off == on,
        f"Other launch settings changed: {[k for k in off.keys() | on.keys() if off.get(k) != on.get(k)]}",
    )
    return {
        "native_policy": policy,
        "drivers": builds,
        "linked_master": before,
        "drain_definitions": boundaries,
        "compiled_inputs": on["compiled_inputs"],
        "source_changes": {
            k: [off_source.get(k), on_source.get(k)]
            for k in sorted(off_source.keys() | on_source.keys())
            if off_source.get(k) != on_source.get(k)
        },
    }


def table(case, scope, kind):
    region = case["object_io"][scope][kind]
    if scope == "full":
        background = case["object_io"].get("background", {}).get(kind, {})
    else:
        background = case.get("background_windows", {}).get(scope, {}).get(kind, {})
    disk = region["disk_read_submit"][1]
    extra = background.get("disk_read_submit", [0, 0])[1]
    return {
        "demand_read": disk - extra,
        "promotion_read": extra,
        "total_read": disk,
        "write": region["disk_write_submit"][1],
        "dram_get": region["get_memory"][1],
    }


def compare(control, run, window_path, metrics, fifo):
    pair = launch_pair(control, run)
    off = read(control / "metrics-on-evict.json")
    require(off["status"] == metrics["status"] == "verified", "Unverified object ledger")
    window, cohorts = measurement_window(window_path)
    require(pair["compiled_inputs"] == [window["input_sha256"]], "Input digest differs")
    for scope in ("warmup", "measurement", "background"):
        for op in ("read", "write"):
            expected = sum(metrics["object_io"][scope][k][f"disk_{op}_submit"][1] for k in TIERS)
            require(
                expected == fifo["source_request_bytes"].get(scope, {}).get(op, 0),
                f"Raw and FIFO attribution differ for {scope} {op}",
            )
    scopes = {}
    for scope in ("warmup", "measurement", "full", "after_anchor", "after_last_response"):
        rows = {k: {"off": table(off, scope, k), "on": table(metrics, scope, k)} for k in TIERS}
        rows["ALL"] = {
            side: {op: sum(rows[k][side][op] for k in TIERS) for op in rows[TIERS[0]][side]}
            for side in ("off", "on")
        }
        for row in rows.values():
            row["net_read_saved"] = row["off"]["total_read"] - row["on"]["total_read"]
        scopes[scope] = rows
    require(
        scopes["after_anchor"]["ALL"]["off"]["total_read"] == 53_545_936_859_136,
        "Wrong device-window baseline",
    )
    for s, name in (("full", "full"), ("after_anchor", "measurement")):
        obj = scopes[s]["ALL"]["on"]
        require(
            (obj["total_read"], obj["write"])
            == (fifo["scopes"][name]["read_bytes"], fifo["scopes"][name]["write_bytes"]),
            "FIFO totals differ",
        )
    summary = read(run / "summary.json")
    return {
        "status": "verified",
        "window_sha256": hashlib.sha256(window_path.read_bytes()).hexdigest(),
        "warmup_source_requests": window["warmup_source_requests"],
        "measurement_source_requests": len(cohorts) - window["warmup_source_requests"],
        "launch": pair,
        "requests": summary["requests"],
        "windows_bytes": scopes,
        "native_promotion": summary["promotion"],
        "counts": {k: n for k, n in summary["counts"].items() if k.startswith("promotion_")},
        "target_anchors_ns": [off["measure_anchor_ns"], metrics["measure_anchor_ns"]],
        "last_responses_ns": [off["last_response_ns"], metrics["last_response_ns"]],
        "end_ns": [off["virtual_end_ns"], metrics["virtual_end_ns"]],
        "background_all_day": metrics["object_io"]["background"],
        "raw_run": str(run.resolve()),
        "events_sha256": metrics["raw_sha256"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("control", type=Path)
    parser.add_argument("run", type=Path)
    parser.add_argument("window", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)

    def save(name, value):
        (args.out / name).write_text(json.dumps(value, indent=2) + "\n")

    save("launch-pair.json", launch_pair(args.control, args.run))
    metrics = audit(args.window, args.run)
    save("metrics-on.json", metrics)
    window, cohorts = measurement_window(args.window)
    fifo = audit_case(window, cohorts, args.run, enabled=True)["metrics"]
    save("fifo-audit.json", fifo)
    save("comparison.json", compare(args.control, args.run, args.window, metrics, fifo))


if __name__ == "__main__":
    main()
