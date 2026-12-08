"""Measure KDA/MLA payloads by PUT/GET source, and verify native on-evict task provenance."""

import argparse
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from kv_ssd_sim.analysis.ledger import decode_event

OPS = (
    "put_complete",
    "get_memory",
    "get_disk",
    "disk_write_submit",
    "disk_read_submit",
    "disk_publish",
    "offload_task_delivered",
    "offload_rejected",
    "offload_unqueued",
    "put_rejected",
    "h2d_complete",
)
GROUPS = {"MLAAttentionSpec": "MLA", "MambaSpec": "KDA"}
TIERS = ("MLA", "KDA")
TOKEN_FIELDS = (
    "prompt_tokens",
    "output_tokens",
    "local_reuse_tokens",
    "external_load_tokens",
    "computed_prompt_tokens",
    "preemptions",
)
FIELD = b'"event": "'


def read(path):
    return json.loads(path.read_bytes())


def require(ok, message):
    if not ok:
        raise ValueError(message)


def counts():
    return {kind: {op: [0, 0] for op in OPS} for kind in TIERS}


def total(groups, op):
    return [sum(groups[k][op][i] for k in TIERS) for i in (0, 1)]


def residency_ns(row):
    return (
        row["residency_time_ns"]
        if row.get("purpose") == "promotion_reoffload"
        else row["put_time_ns"]
    )


def put_source(row):
    return tuple(row[k] for k in ("request", "rank", "group", "owner", "bytes", "job"))


class NativeTasks:
    """Keep only current residencies and pending writes. Follow one disk read to H2D."""

    def __init__(self):
        self.memory = {}
        self.pending = {}
        self.disk = set()
        self.examples = {}
        self.sample = None
        self.max_delay_ns = 0

    def accept(self, name, r):
        k, now = r["key"], r["time_ns"]
        if name == "put_complete":
            require(k not in self.memory and k not in self.disk, "PUT replaced a live replica")
            self.memory[k] = now, put_source(r)
        elif name == "promotion_published":
            require(k in self.disk and k not in self.memory, "Promotion did not start from disk")
            self.memory[k] = now, (None, None, r["group"], r["target_owner"], r["bytes"], None)
        elif name == "get_memory":
            require(k in self.memory, "Memory GET lacks a published memory replica")
        elif name == "offload_task_delivered":
            require(
                k not in self.pending and k not in self.disk,
                "Duplicate or already published native task",
            )
            require(
                self.memory[k] == (residency_ns(r), put_source(r)),
                "Task belongs to a different PUT",
            )
            require(residency_ns(r) <= now == r["task_time_ns"], "Task delivery time mismatch")
            self.pending[k] = (now, None, None)
            if r.get("purpose") != "promotion_reoffload":
                self.max_delay_ns = max(self.max_delay_ns, now - r["put_time_ns"])
        elif name in ("disk_write_submit", "disk_publish", "offload_rejected"):
            task, submit, io = self.pending[k]
            require(
                self.memory[k] == (residency_ns(r), put_source(r))
                and task == r["task_time_ns"] <= now,
                "Offload lost the producing residency or task time",
            )
            if name == "disk_write_submit":
                require(submit is None, "Double submission")
                self.pending[k] = task, now, r["io_id"]
            elif name == "offload_rejected":
                require(submit is None, "Published or submitted NACK")
                del self.pending[k]
            else:
                require(
                    submit is not None and submit <= now and r["io_id"] == io,
                    "Publication lacks matching I/O",
                )
                self.disk.add(k)
                if self.sample is None:
                    self.examples[k] = {
                        "key": k,
                        "group": r["group"],
                        "bytes": r["bytes"],
                        "owner": r["owner"],
                        "put_request": r["request"],
                        "put_rank": r["rank"],
                        "put_ns": residency_ns(r),
                        "delivered_ns": task,
                        "write_submit_ns": submit,
                        "write_io_id": io,
                        "publish_ns": now,
                        "bucket_id": r["bucket_id"],
                    }
                del self.pending[k]
        elif name == "evict_memory":
            require(k not in self.pending, "Native offload lost its pinned source")
            del self.memory[k]
            if k in self.examples:
                self.examples[k]["memory_evicted_ns"] = now
        elif name == "evict_disk":
            self.disk.remove(k)
            self.examples.pop(k, None)
        elif name == "get_disk":
            require(
                k in self.disk and k not in self.memory,
                "Disk GET lacks a published disk-only replica",
            )
            if self.sample is None:
                self.sample = self.examples[k]
                require(
                    "memory_evicted_ns" in self.sample, "Missing memory release before disk read"
                )
                self.sample.update(
                    read_request=r["request"],
                    read_rank=r["rank"],
                    restore_id=r["restore_id"],
                    get_disk_ns=now,
                )
                self.examples.clear()
        elif (
            self.sample is not None
            and r.get("restore_id") == self.sample["restore_id"]
            and name in ("disk_read_submit", "disk_read_complete", "h2d_complete", "get_complete")
        ):
            require(
                k == self.sample["key"] and r["request"] == self.sample["read_request"],
                "Restore identity mismatch",
            )
            self.sample[name + "_ns"] = now
            if name == "disk_read_submit":
                self.sample["read_io_id"] = r["io_id"]

    def finish(self):
        require(not self.pending, "Unfinished native offload tasks at final boundary")
        if self.sample is not None:
            phases = [
                "put",
                "delivered",
                "write_submit",
                "publish",
                "memory_evicted",
                "get_disk",
                "disk_read_submit",
                "disk_read_complete",
                "h2d_complete",
                "get_complete",
            ]
            times = [self.sample[p + "_ns"] for p in phases]
            require(times == sorted(times), "Disk restore exemplar is incomplete or out of order")
        return {
            "first_disk_restore": self.sample,
            "max_put_to_delivery_ns": self.max_delay_ns,
            "final_memory_replicas": len(self.memory),
            "final_disk_replicas": len(self.disk),
        }


def audit(window_path, run):
    window, launch = read(window_path), read(run / "launch.json")
    summary, ssd, restore = [
        read(run / n) for n in ("summary.json", "ssd-summary.json", "restore-summary.json")
    ]
    require(
        summary["status"] == "complete" and launch["scheduler"]["save_decode_cache"],
        "Incomplete or wrong mode",
    )
    require(
        [r["sha256"] for r in launch["compiled_inputs"]] == [window["input_sha256"]],
        "Input SHA mismatch",
    )
    warm = window["warmup_source_requests"]
    cohorts = {
        r["id"]: "warmup" if i < warm else "measurement"
        for i, r in enumerate(window["source_requests"])
    }
    requests = {r["id"]: r for r in read(run / "requests.json")}
    require(
        requests.keys() == cohorts.keys() and len(requests) == summary["requests"],
        "Request identity mismatch",
    )
    anchor = requests[window["anchor"]]["admitted_ns"]
    last = max(r["finished_ns"] for r in requests.values())
    require(
        anchor == ssd["anchors"][0]["time_ns"] and last == ssd["last_request_finished_ns"],
        "Wrong time boundary",
    )
    group = {
        v["group"]: GROUPS[v["spec"]]
        for v in read(ROOT / "configs/kimi-k3-b300-step2/resolved.json")["groups"]
    }
    regions = {
        s: counts() for s in ("warmup", "measurement", "after_anchor", "after_last_response")
    }
    promoted = launch["store"].get("promotion_on_hit", False)
    background_windows = {}
    if promoted:
        regions["background"] = counts()
        background_windows = {s: counts() for s in ("after_anchor", "after_last_response")}
    save_bytes = Counter()
    tokens = {s: Counter() for s in ("warmup", "measurement", "full")}
    for rid, req in requests.items():
        for scope in (cohorts[rid], "full"):
            tokens[scope].update({n: req[n] for n in TOKEN_FIELDS})
            tokens[scope]["requests"] += 1
    tasks = NativeTasks() if launch["store"].get("offload_on_evict", False) else None
    relevant = set(OPS) | {"save_queued", "measurement_anchor"}
    if tasks:
        relevant.update(
            {
                "evict_memory",
                "evict_disk",
                "disk_read_complete",
                "get_complete",
                "promotion_published",
            }
        )
    names = {op.encode(): op for op in relevant}
    journal = run / "events.jsonl"
    stat = journal.stat()
    sha = hashlib.sha256()
    anchors = 0
    with journal.open("rb") as stream:
        for line in stream:
            sha.update(line)
            start = line.index(FIELD, 0, 100) + len(FIELD)
            name = names.get(line[start : line.index(b'"', start)])
            if name is None:
                continue
            row = decode_event(line)
            now = row["time_ns"]
            if name == "measurement_anchor":
                require(row["request"] == window["anchor"] and now == anchor, "Invalid raw anchor")
                anchors += 1
                continue
            if name == "save_queued":
                save_bytes[cohorts[row["request"]]] += row["copy_bytes"]
                continue
            if tasks:
                tasks.accept(name, row)
            if name not in OPS:
                continue
            kind, size = group[row["group"]], row["bytes"]
            source = (
                "background"
                if row.get("purpose") in ("promotion", "promotion_reoffload")
                else cohorts[row["request"]]
            )
            if promoted and source == "background":
                for scope, include in (
                    ("after_anchor", now >= anchor),
                    ("after_last_response", now > last),
                ):
                    if include:
                        bg_cell = background_windows[scope][kind][name]
                        bg_cell[0] += 1
                        bg_cell[1] += size
            cell = regions[source][kind][name]
            cell[0] += 1
            cell[1] += size
            if now >= anchor:
                cell = regions["after_anchor"][kind][name]
                cell[0] += 1
                cell[1] += size
            if now > last:
                cell = regions["after_last_response"][kind][name]
                cell[0] += 1
                cell[1] += size
    end = journal.stat()
    require(
        (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
        == (end.st_dev, end.st_ino, end.st_size, end.st_mtime_ns)
        and anchors == 1,
        "Journal or boundary changed",
    )
    full = regions["full"] = counts()
    for k in TIERS:
        for op in OPS:
            full[k][op] = [
                sum(v)
                for v in zip(
                    *(
                        regions[s][k][op]
                        for s in ("warmup", "measurement", "background")
                        if s in regions
                    ),
                    strict=True,
                )
            ]
    for op in OPS:
        require(
            total(full, op) == [summary[key].get(op, 0) for key in ("counts", "bytes")],
            f"Whole-journal count or bytes differ for {op}",
        )
    for scope in ("warmup", "measurement"):
        require(
            save_bytes[scope] == total(regions[scope], "put_complete")[1],
            "D2H differs from accepted PUT payload",
        )
    for scope in ("warmup", "measurement", "full"):
        for k, stats in regions[scope].items():
            require(
                stats["get_disk"]
                == [
                    value - bg
                    for value, bg in zip(
                        stats["disk_read_submit"],
                        regions["background"][k]["disk_read_submit"]
                        if promoted and scope == "full"
                        else (0, 0),
                        strict=True,
                    )
                ],
                "Foreground GET and SSD restore totals differ",
            )
            require(
                stats["disk_write_submit"] == stats["disk_publish"],
                "SSD submitted/published totals differ",
            )
            require(
                stats["h2d_complete"]
                == [sum(v) for v in zip(stats["get_disk"], stats["get_memory"], strict=True)],
                "H2D payload differs from memory and SSD GETs",
            )
            if tasks:
                require(
                    stats["offload_task_delivered"]
                    == [
                        sum(v)
                        for v in zip(stats["disk_publish"], stats["offload_rejected"], strict=True)
                    ],
                    "Native delivered/acknowledged tasks differ",
                )
    for name, op in (("get_memory", "memory"), ("get_disk", "disk")):
        require(total(full, name)[1] == restore["h2d_bytes"][op], "H2D restore ledger mismatch")
    for name, scope in (("full", "full"), ("after_anchor", "measurement")):
        for prefix in ("read", "write"):
            require(
                total(regions[name], "disk_" + prefix + "_submit")[1]
                == ssd["scopes"][scope][prefix + "_bytes"],
                "SSD demand file differs from raw journal",
            )
    require(
        sum(
            total(regions["after_last_response"], op)[1]
            for op in ("disk_read_submit", "disk_write_submit")
        )
        == ssd["submitted_after_last_finish_bytes"],
        "Tail ledger mismatch",
    )
    return {
        "status": "verified",
        "run": str(run.resolve()),
        "mode": "on_evict" if tasks else "eager",
        "raw_sha256": sha.hexdigest(),
        "raw_bytes": stat.st_size,
        "measure_anchor_ns": anchor,
        "last_response_ns": last,
        "virtual_end_ns": summary["virtual_end_ns"],
        "columns": ["occurrences", "bytes"],
        "object_io": regions,
        **(
            {"background_windows": background_windows, "native_promotion": summary["promotion"]}
            if promoted
            else {}
        ),
        "tokens": tokens,
        "d2h_save_bytes_by_source": save_bytes,
        "h2d_bytes": restore["h2d_bytes"],
        "events": {
            k: summary["counts"].get(k, 0)
            for k in (
                "evict_memory",
                "evict_disk",
                "offload_task_delivered",
                "disk_publish",
                "offload_rejected",
                "offload_unqueued",
                "put_rejected",
            )
        },
        "eviction_bytes": {k: summary["bytes"].get(k, 0) for k in ("evict_memory", "evict_disk")},
        "ssd_windows": ssd["scopes"],
        "tail_submitted_bytes": ssd["submitted_after_last_finish_bytes"],
        "tail_completed_bytes": ssd["completed_after_last_finish_bytes"],
        "native_task_audit": tasks.finish() if tasks else None,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("window", type=Path)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    print(json.dumps(audit(args.window, args.run), indent=2))
