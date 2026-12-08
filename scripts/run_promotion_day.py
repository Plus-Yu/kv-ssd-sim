"""Run the frozen n15 promotion ablation, record live progress, and audit the closed trial."""

import argparse
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import tarfile
import time
from datetime import datetime
from pathlib import Path

from compare_promotion import launch_pair

from kv_ssd_sim.adapters.mooncake import build_info
from kv_ssd_sim.core.paths import PROJECT_ROOT as ROOT

CONTROL = ROOT / "evidence/kvlab-day-on-evict-20261207"
TRACE = ROOT / ".object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo/input-day"
FROZEN = {
    "input.json": "c3e6327ebf0eadf8ac50751988945215608de3dc167e55b969553b9a5f740c8e",
    "window.json": "08fd46b6fad80b1b2602e063873de3b9d9c15c6facb29e9c941aaa1e6b13a483",
}


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def write(path, **fields):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(
        json.dumps({"at": datetime.now().astimezone().isoformat(), **fields}, indent=2) + "\n"
    )
    os.replace(tmp, path)


def run(case, gates):
    if not os.path.ismount("/data") or not case.is_relative_to(Path("/data/yzh")):
        raise ValueError("Select a new trial directory under the n15 data volume")
    binary, native = build_info()
    for name, expected in FROZEN.items():
        if digest(TRACE / name) != expected:
            raise ValueError(f"Changed frozen input {name}")
    for gate in ("off-no-pressure", "off-pressure", "on-repeat"):
        report = read(gates / f"{gate}.json")
        if report["status"] != "passed" or not report["output_sha256"]["events.jsonl"]:
            raise ValueError(f"Incomplete short-window regression: {gate}")
        if (
            gate.startswith("off-")
            and report["verified_driver_change"]["executable_sha256"]["after"]
            != native["executable_sha256"]
        ):
            raise ValueError("Driver differs from the accepted gate")
    run_dir = case / "run"
    cmd = [
        "/usr/bin/time",
        "-o",
        str(case / "run.time"),
        "-f",
        "%e s wall, %M KiB peak RSS, %x exit",
        sys.executable,
        "-m",
        "kv_ssd_sim",
        "simulate",
        str(TRACE / "input.json"),
        "--profile",
        "reference-context",
        "--volume-service",
        "4x",
        "--save-decode-cache",
        "--offload-on-evict",
        "--promotion-on-hit",
        "--promotion-admission-threshold",
        "2",
        "--data-root",
        "/data/yzh",
        "--min-free-gib",
        "300",
        "--output",
        str(run_dir),
    ]
    window = read(TRACE / "window.json")
    rows, warm = window["source_requests"], window["warmup_source_requests"]
    ids = {row["id"].encode(): i for i, row in enumerate(rows)}
    if (len(ids), warm) != (14216, 6285):
        raise ValueError("Unexpected input coverage")
    pattern = re.compile(rb'"event": "request_finished", "request": "([^"]+)"')
    with (case / "run.log").open("x") as log:
        p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        progress = {
            "pid": p.pid,
            "warm_expected": warm,
            "measurement_expected": len(ids) - warm,
            "warm_finished": 0,
            "measurement_finished": 0,
        }
        write(case / "progress.json", phase="startup", **progress)
        try:
            while not (run_dir / "launch.json").exists() and p.poll() is None:
                time.sleep(1)
            launch = read(run_dir / "launch.json")
            comparison = launch_pair(CONTROL, run_dir)
            place = read(run_dir / "output-storage.json")
            if launch["native_master"] != native or Path(place["physical_output"]) != run_dir:
                raise ValueError("Incorrect output location or executable")
            files = dict(launch["source_sha256"])
            for name in (
                "native/object_replay_master.cpp",
                "scripts/build_object_master.py",
                "scripts/run_promotion_day.py",
                "scripts/compare_promotion.py",
                "scripts/audit_offload_policy.py",
                "scripts/compare_decode_pair.py",
                "scripts/check_public_replay.py",
                "scripts/compare_volume_replay.py",
            ):
                files[name] = digest(ROOT / name)
            with tarfile.open(case / "sources.tar.xz", "x:xz") as archive:
                for n, sha in sorted(files.items()):
                    if digest(ROOT / n) != sha:
                        raise ValueError(f"Source changed since launch: {n}")
                    archive.add(ROOT / n, arcname=n)
            write(
                case / "launch-checked.json",
                argv=cmd,
                driver=str(binary),
                input_sha256=FROZEN,
                head=subprocess.check_output(
                    ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
                ).strip(),
                source_archive_sha256=digest(case / "sources.tar.xz"),
                sources=files,
                placement=place,
                comparison=comparison,
            )
        except BaseException:
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
            p.wait()
            raise
        finished = set()
        with (run_dir / "events.jsonl").open("rb") as raw:
            while True:
                size = os.fstat(raw.fileno()).st_size
                while raw.tell() < size and len(finished) < len(ids):
                    start = raw.tell()
                    chunk = raw.read(min(8 * 1024**2, size - start))
                    end = chunk.rfind(b"\n") + 1
                    if not end:
                        raw.seek(start)
                        if len(chunk) < 8 * 1024**2:
                            break
                        chunk = raw.readline()
                        if not chunk.endswith(b"\n"):
                            raw.seek(start)
                            break
                        end = len(chunk)
                    for m in pattern.finditer(chunk, 0, end):
                        i = ids[m[1]]
                        if i in finished:
                            raise ValueError("Duplicate request completion")
                        finished.add(i)
                        progress["warm_finished" if i < warm else "measurement_finished"] += 1
                    raw.seek(start + end)
                phase = "foreground" if len(finished) < len(ids) else "export_and_restore_audit"
                write(case / "progress.json", phase=phase, raw_bytes=size, **progress)
                if p.poll() is not None:
                    break
                time.sleep(30)
        if (
            p.returncode
            or len(finished) != len(ids)
            or read(run_dir / "summary.json")["status"] != "complete"
        ):
            raise RuntimeError(
                f"Formal trial did not complete, exit {p.returncode}, see {case / 'run.log'}"
            )
    write(case / "progress.json", phase="paired_audit", **progress)
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts/compare_promotion.py"),
            str(CONTROL),
            str(run_dir),
            str(TRACE / "window.json"),
            str(case / "audit"),
        ],
        check=True,
    )
    if read(case / "audit/comparison.json")["status"] != "verified":
        raise ValueError("Comparison is incomplete")
    write(case / "progress.json", phase="verified", **progress)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    parser.add_argument("gates", type=Path)
    args = parser.parse_args()
    run(args.case.resolve(strict=True), args.gates)
