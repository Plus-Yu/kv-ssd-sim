"""Compile the two independently selected kvlab windows for the 4× Decode-save pairs."""

import argparse
import hashlib
import json
import sqlite3
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from kv_ssd_sim.workload.compiler import compile_window
from kv_ssd_sim.workload.corpus import SHA256
from kv_ssd_sim.workload.windows import candidates

WINDOWS = (
    (9924, 10057, "53946db8dbfb4eb57fd827d08c4333552023879d3dd9dd34659af02c937ab6b4"),
    (179694, 180052, "3e93908a466d5ac9c48d3a6b8b247975d21c80d68e28d0b8560c70c89ae412df"),
)


def prepare(source, audit_dir, output):
    audit = json.loads((audit_dir / "audit.json").read_bytes())
    if audit["source_sha256"] != SHA256 or source.stat().st_size != audit["source_size"]:
        raise ValueError("The pilot definitions require the audited 40-day replay-v5 source")
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(dir=output.parent) as staging,
        sqlite3.connect(
            (audit_dir / "index.sqlite").resolve().as_uri() + "?mode=ro", uri=True
        ) as db,
    ):
        out = Path(staging) / "results"
        out.mkdir()
        choices = {
            (w["first_index"], w["last_index"]): w for w in candidates(db, 1048576, 40 * 86400, 359)
        }
        for first, last, digest in WINDOWS:
            choice = choices[first, last]
            count = last - first + 1
            keys = [
                f"{sid}/{rid}"
                for sid, rid in db.execute(
                    "SELECT sid,request_id FROM calls ORDER BY at,sid,seq LIMIT ? OFFSET ?",
                    (count, first),
                )
            ]
            if hashlib.sha256("".join(k + "\n" for k in keys).encode()).hexdigest() != digest:
                raise ValueError(f"Source request order differs in rows {first}–{last}")
            choice = dict(
                choice,
                anchor=keys[32],
                warmup_source_requests=32,
                selection_rule="fixed reviewed source index bounds, source row 33 sets the measurement anchor",
            )
            result = compile_window(source, db, choice, out / f"input-{count}", 1048576, SHA256)
            if [r["id"] for r in result["source_requests"]] != keys:
                raise ValueError(f"Compiled request order differs for the {count}-request window")
        out.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--audit", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    prepare(args.source, args.audit, args.output)
