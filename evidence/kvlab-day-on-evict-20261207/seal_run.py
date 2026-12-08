"""Wait for this day's completed audits, verify the original files, and publish small evidence."""

import fcntl
import hashlib
import json
import os
from datetime import datetime
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

root = Path.cwd()
case = Path(sys.argv[1])
run = case / "run"
name = "kvlab-day-on-evict-20261207"
evidence = root / "evidence" / name
old = root / "evidence/kvlab-day-4x-20261126"
chapter = root / "docs/05-对象回放与外推"
report = chapter / "Decode保存开启与On-Evict整日实验结果.md"
plan = chapter / "Decode保存开启与On-Evict整日实验交接计划.md"
binaries = ("master", "build.json")
audits = ("metrics-eager", "metrics-on-evict", "ssd-by-source", "audit")
read = lambda path: json.loads(path.read_bytes())


def stamp():
    return datetime.now().astimezone().isoformat()


def check(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    before = path.stat()
    with path.open("rb") as f:
        value = hashlib.file_digest(f, "sha256").hexdigest()
    after = path.stat()
    check((before.st_size, before.st_ino, before.st_mtime_ns, before.st_dev)
          == (after.st_size, after.st_ino, after.st_mtime_ns, after.st_dev),
          f"File changed while hashing: {path}")
    return value


def publish(path, data):
    if isinstance(data, str):
        data = data.encode()
    if path.exists():
        check(path.read_bytes() == data, f"Refusing to replace a changed file: {path}")
        return
    with NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(data)
        tmp = Path(f.name)
    tmp.chmod(0o664)
    tmp.replace(path)


def status(stage, **values):
    target = case / "seal-status.json"
    tmp = target.with_suffix(".new")
    tmp.write_text(json.dumps(dict(time=stamp(), phase=stage, **values), indent=2) + "\n")
    tmp.replace(target)
    print(stamp(), stage, flush=True)


def wait_for_audits():
    status("waiting_for_native_and_audits")
    while True:
        for label in ("run", *audits):
            timing = case / (label + ".time")
            if timing.is_file():
                log = timing.read_text().strip()
                if log and log.endswith(" exit") and not log.endswith(", 0 exit"):
                    raise RuntimeError(f"{label}: {log}, see {case}/{label}.log")
        if "Traceback (most recent call last)" in (case / "postprocess.log").read_text():
            raise RuntimeError("Offline audit supervisor reported failure. See postprocess.log.")
        if (all((case / (label+".json")).is_file() for label in audits)
                and read(case / "progress.json")["phase"] == "native_complete"):
            break
        time.sleep(45)


def seal():
    if (case / "final-verification.json").exists():
        subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=evidence, check=True)
        check(report.read_bytes() == (evidence / "report.md").read_bytes(), "Document drift")
        return
    wait_for_audits()
    status("verifying_frozen_case")
    prov = read(evidence / "launch-provenance.json")
    launch_check = prov["launch_check"]
    check(read(run / "summary.json")["status"] == "complete", "Incomplete simulation")
    check((case / "run.time").read_text().strip().endswith(", 0 exit"), "Simulation exit")
    for label in audits:
        check((case / (label + ".time")).read_text().strip().endswith(", 0 exit"), label)
    check(digest(run / "launch.json") == launch_check["launch_sha256"], "New launch SHA")
    check(digest(Path(prov["baseline"]) / "launch.json") == launch_check["baseline_sha256"],
          "Eager launch SHA")
    check(digest(case / "build/master") == launch_check["build_sha256"], "Native binary SHA")
    check(digest(Path(prov["input"])) == prov["input_sha256"], "Frozen input SHA")
    check(digest(Path(prov["window"])) == prov["window_sha256"], "Frozen window SHA")
    check(digest(evidence / "launch-sources.tar.xz") == prov["launch_source_archive_sha256"],
          "Launch source snapshot SHA")
    for tool in ("scripts/compare_offload_policy.py","scripts/audit_offload_policy.py",
                 "scripts/audit_decode_submissions.py","scripts/compare_decode_pair.py",
                 "scripts/compare_volume_replay.py","scripts/check_public_replay.py",
                 "src/kv_ssd_sim/analysis/ledger.py"):
        check(digest(root / tool) == prov["source_sha256"][tool], f"Auditor changed: {tool}")
    sub = read(run / "output-storage.json")
    check(run.resolve() == Path(sub["physical_output"]) and
          run.stat().st_dev == Path("/data").stat().st_dev == sub["filesystem_device"],
          "Physical data-volume location")
    subprocess.run(["sha256sum","--quiet","-c","SHA256SUMS"], cwd=old, check=True)
    status("comparing_audits")
    sys.path.insert(0, str(root / "scripts"))
    from compare_offload_policy import compare, save
    from report_offload_policy import render
    e, n = [read(case / (label + ".json")) for label in audits[:2]]
    result = compare(e, n, read(old / "raw-day-on.json"), read(case / "ssd-by-source.json"),
                     read(old / "day-on-audited.json")["report"]["metrics"], read(case / "audit.json"))
    out = case / "comparison"
    if not out.exists():
        save(result, out)
    else:
        check(read(out / "comparison.json") == result, "Earlier comparison differs")
    status("hashing_closed_raw_files")
    entries = {}
    for f in sorted(run.iterdir()):
        if not f.is_file(): continue
        entries[f.name] = dict(path=str(f.resolve()), size=f.stat().st_size, sha256=digest(f))
    check(entries["events.jsonl"]["sha256"] == n["raw_sha256"]
          and entries["events.jsonl"]["size"] == n["raw_bytes"], "Independent raw-journal SHA")
    raw = dict(case=str(case), run=str(run), files=entries, baseline_events={
        "path":str(Path(prov["baseline"]) / "events.jsonl"), "size":e["raw_bytes"], "sha256":e["raw_sha256"]})
    status("publishing_evidence")
    publish(evidence / "raw-files.json", json.dumps(raw,indent=2) + "\n")
    for p in [*(case / (n + ".json") for n in audits), out / "object-io.csv", out / "comparison.json",
              case / "run.time", case / "stages.jsonl", case / "progress.json", case / "launch-checked.json"]:
        publish(evidence / p.name, p.read_bytes())
    for name in audits:
        publish(evidence / (name + ".time"), (case/(name+".time")).read_bytes())
    for filename in ("run_formal.py","run_post.py","seal_run.py"):
        publish(evidence / filename, (case / filename).read_bytes())
    publish(evidence / "report_offload_policy.py", (root / "scripts/report_offload_policy.py").read_bytes())
    contents = render(result, evidence, (case/"run.time").read_text())
    # This copy is sealed as an exact file. The reading copy lives in the docs chapter.
    publish(evidence / "report.md", contents)
    publish(report, contents)
    manifest = "".join(f"{digest(p)}  {p.name}\n" for p in sorted(evidence.iterdir())
                       if p.is_file() and p.name != "SHA256SUMS")
    publish(evidence / "SHA256SUMS", manifest)
    subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=evidence, check=True)
    body = plan.read_text()
    link = f"[整日结果与对象账本]({report.name})"
    if link not in body:
        with plan.open("a") as doc:
            doc.write(f"\n## 执行结果\n\n14,216 条请求已完成，原生、恢复与两份 SSD 归属账本已对账，校验清单已复验。{link}\n")
    receipt = dict(verified=True, sealed_at=stamp(), native_status="complete", inputs=14216,
                   warmup=6285, measurement=7931, case=str(case),
                   raw_sha256=n["raw_sha256"], evidence=str(evidence),
                   sha256sums_sha256=digest(evidence/"SHA256SUMS"), report=str(report))
    publish(case/"final-verification.json", json.dumps(receipt,ensure_ascii=False,indent=2)+"\n")
    status("sealed", report=str(report), evidence=str(evidence))


if __name__ == "__main__":
    with (case/"seal.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            seal()
        except BaseException as error:
            status("needs_attention", error=repr(error))
            raise
