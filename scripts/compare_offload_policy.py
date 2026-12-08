"""Compare two audited Decode-on runs sharing one input and the same logical SSD."""

import argparse
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_offload_policy import TIERS, read, require, total

MEASURES = {
    "dram_put": "put_complete",
    "dram_get": "get_memory",
    "ssd_write": "disk_write_submit",
    "ssd_read": "disk_read_submit",
}
SCOPES = ("measurement", "warmup", "full", "after_anchor", "after_last_response")


def match_launches(eager, deferred):
    a, b = read(eager / "launch.json"), read(deferred / "launch.json")
    before, after = a.pop("native_master"), b.pop("native_master")
    builds = {}
    for k in ("driver_source_sha256", "executable_sha256", "builder_sha256"):
        builds[k] = {"eager": before.pop(k), "on_evict": after.pop(k)}
    require(before == after, "Underlying Mooncake library, revision or toolchain differs")
    sa, sb = a.pop("source_sha256"), b.pop("source_sha256")
    changed = {
        k: {"eager": sa.get(k), "on_evict": sb.get(k)}
        for k in sorted(sa.keys() | sb.keys())
        if sa.get(k) != sb.get(k)
    }
    for case in (a, b):
        case["compiled_inputs"] = [v["sha256"] for v in case["compiled_inputs"]]
    require(
        not a["store"].pop("offload_on_evict", False)
        and b["store"].pop("offload_on_evict") is True,
        "Expected a genuine eager/on-evict contrast",
    )
    require(
        a["scheduler"]["save_decode_cache"]
        and a["scheduler"]["prefix_cache_retention_interval"] == 1536,
        "Expected native Decode checkpointing",
    )
    require(
        a["service_model"].replace("eager offload", "on-evict offload") == b.pop("service_model"),
        "Unexpected service model",
    )
    a.pop("service_model")
    policy = b.pop("offload_policy")
    require(
        policy
        == {
            "enable_offload": True,
            "offload_on_evict": True,
            "offload_force_evict": False,
            "promotion_on_hit": False,
            "offloading_queue_limit": 50000,
            "offload_cap_ratio": 0.5,
            "bucket_eviction": "FIFO",
            "flush_partial_buckets": True,
        },
        "Unexpected native policy",
    )
    boundaries = {k: l["clock"].pop("final_boundary") for k, l in (("eager", a), ("on_evict", b))}
    require(
        a == b,
        "Effective settings differ outside the documented policy and implementation identities",
    )
    return {
        "native_policy": policy,
        "native_builds": builds,
        "linked_mooncake": before,
        "changed_python_sources": changed,
        "final_boundary_descriptions": boundaries,
        "effective_settings_match": True,
    }


def verify_ledger(measured, independent, native):
    scopes = measured["object_io"]
    for name, ledger in (
        ("full", independent["full"]),
        ("warmup", independent["source_request"]["warmup"]),
        ("measurement", independent["source_request"]["measurement"]),
        ("after_anchor", independent["target_after_anchor"]),
    ):
        for op in ("read", "write"):
            event = f"disk_{op}_submit"
            for kind in TIERS:
                require(
                    scopes[name][kind][event][1] == ledger["by_type"][kind][op],
                    "Independent source/type bytes differ",
                )
            require(
                total(scopes[name], event)[1] == ledger["bytes"][op], "Independent total differs"
            )
            if name in ("warmup", "measurement"):
                require(
                    ledger["bytes"][op] == native["source_request_bytes"][name][op],
                    "Native FIFO source audit differs",
                )
    if "raw_event_sha256" in independent:
        require(
            independent["raw_event_sha256"] == measured["raw_sha256"],
            "Archived journal SHA differs",
        )
    require(
        native["anchor"]["time_ns"] == independent["anchor_ns"] == measured["measure_anchor_ns"],
        "Anchor differs",
    )


def difference(a, b):
    return {"eager": a, "on_evict": b, "delta": b - a}


def values(case, scope, kind, op):
    by_type = case["object_io"][scope]
    return total(by_type, op) if kind == "ALL" else by_type[kind][op]


def compare(eager, deferred, old_raw, new_raw, old_audit, new_audit):
    verify_ledger(eager, old_raw, old_audit)
    verify_ledger(deferred, new_raw, new_audit)
    require(old_raw["input_sha256"] == new_raw["input_sha256"], "Trace SHA mismatch")
    settings = match_launches(Path(eager["run"]), Path(deferred["run"]))
    for m in (eager, deferred):
        require(
            m["tokens"]["warmup"]["requests"] == 6285
            and m["tokens"]["measurement"]["requests"] == 7931,
            "Unexpected size of the frozen day",
        )
    results = {}
    for name in SCOPES:
        results[name] = {}
        for kind in (*TIERS, "ALL"):
            data = results[name][kind] = {}
            for metric, op in MEASURES.items():
                a, b = values(eager, name, kind, op), values(deferred, name, kind, op)
                data[metric] = {"objects": difference(a[0], b[0]), "bytes": difference(a[1], b[1])}
            if name in ("warmup", "measurement", "full"):
                ratio = {
                    m: data["ssd_write"]["bytes"][m] / data["dram_put"]["bytes"][m]
                    if data["dram_put"]["bytes"][m]
                    else None
                    for m in ("eager", "on_evict")
                }
                ratio["delta"] = (
                    ratio["on_evict"] - ratio["eager"] if None not in ratio.values() else None
                )
                data["write_to_put_ratio"] = ratio
    token_diff = {
        s: {k: difference(v, deferred["tokens"][s][k]) for k, v in e.items()}
        for s, e in eager["tokens"].items()
    }
    decisions = {}
    for tag, case in (("eager", eager), ("on_evict", deferred)):
        events = case["events"]
        delivered = events["disk_publish"] + events["offload_rejected"]
        if tag == "on_evict":
            require(delivered == events["offload_task_delivered"], "Native delivery count mismatch")
        decisions[tag] = {
            **events,
            "offload_task_delivered": delivered,
            "delivery_count_source": "actual heartbeat"
            if tag == "on_evict"
            else "closed publications + explicit NACKs",
            "eviction_bytes": case["eviction_bytes"],
            "h2d_bytes": case["h2d_bytes"],
            "d2h_save_bytes_by_source": case["d2h_save_bytes_by_source"],
            "ssd_windows": case["ssd_windows"],
            "tail_completed_bytes": case["tail_completed_bytes"],
            "measure_anchor_ns": case["measure_anchor_ns"],
            "last_response_ns": case["last_response_ns"],
            "end_ns": case["virtual_end_ns"],
        }
    return {
        "verified": True,
        "input_sha256": new_raw["input_sha256"],
        "counts_and_bytes": results,
        "input_token_work": token_diff,
        "mechanisms": decisions,
        "launch_comparison": settings,
        "eager_raw_sha256": eager["raw_sha256"],
        "on_evict_raw_sha256": deferred["raw_sha256"],
        "first_natural_disk_restore": deferred["native_task_audit"]["first_disk_restore"],
        "max_put_to_delivery_ns": deferred["native_task_audit"]["max_put_to_delivery_ns"],
    }


def save(result, out):
    if out.exists():
        raise FileExistsError(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out.parent) as tmp:
        folder = Path(tmp) / "result"
        folder.mkdir()
        (folder / "comparison.json").write_text(json.dumps(result, indent=2) + "\n")
        with (folder / "object-io.csv").open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(
                ["scope", "type", "metric", "unit", "eager", "on_evict", "on_evict_minus_eager"]
            )
            for scope, types in result["counts_and_bytes"].items():
                for kind, metrics in types.items():
                    for metric, record in metrics.items():
                        units = {"fraction": record} if metric == "write_to_put_ratio" else record
                        for unit, triple in units.items():
                            writer.writerow(
                                [
                                    scope,
                                    kind,
                                    metric,
                                    unit,
                                    *(triple[k] for k in ("eager", "on_evict", "delta")),
                                ]
                            )
        folder.rename(out)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("baseline_evidence", type=Path)
    p.add_argument("case_root", type=Path)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    root = args.case_root
    old = args.baseline_evidence
    result = compare(
        read(root / "metrics-eager.json"),
        read(root / "metrics-on-evict.json"),
        read(old / "raw-day-on.json"),
        read(root / "ssd-by-source.json"),
        read(old / "day-on-audited.json")["report"]["metrics"],
        read(root / "audit.json"),
    )
    save(result, args.output)
