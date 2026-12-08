"""Compile complete, dependency-covered kvlab arrivals with a continuous warm history."""

import hashlib
import json
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from .compiler import source_row, token_recipe
from .corpus import LIMITS, MS, NS, REVISION, block_spec, dump, session_calls
from .recipes import prompt_bytes


def day_bounds(db, day, timezone):
    local_date = date.fromisoformat(day)
    zone = ZoneInfo(timezone)
    boundaries = [
        int(datetime.combine(d, time.min, zone).timestamp()) * NS
        for d in (local_date, local_date + timedelta(days=1))
    ]
    first, last = db.execute("SELECT min(at),max(at) FROM calls").fetchone()
    if first is None or not first < boundaries[0] < boundaries[1] <= last:
        raise ValueError("The source must cover the full local date and its preceding warmup")
    return first, *boundaries


def compile_interval(source, db, out, bounds, limit, source_sha):
    start, measure, until = bounds
    bit = 1 << LIMITS.index(limit)
    selected = list(
        db.execute(
            """SELECT sid,seq,request_id,at,finish,n_in,n_out FROM calls
           WHERE at>=? AND at<? AND (closed & ?) != 0 ORDER BY at,sid,seq""",
            (start, until, bit),
        )
    )
    warm = sum(r[3] < measure for r in selected)
    if not 0 < warm < len(selected):
        raise ValueError("The interval needs eligible requests on both sides of measurement start")
    anchor = f"{selected[warm][0]}/{selected[warm][2]}"
    sessions = defaultdict(list)
    for pos, (sid, *fields) in enumerate(selected):
        sessions[sid].append((pos, *fields))
    rows = [None] * len(selected)
    seeds, seed_index, lengths = [], {}, {}
    prefix_audit = Counter()
    # The source is stored by session. Stage block descriptors on disk so canonical
    # lengths are learned in global source order without retaining full raw sessions.
    with closing(sqlite3.connect("")) as staging, source.open("rb") as stream:
        staging.execute("CREATE TABLE parts (pos INTEGER PRIMARY KEY, blocks TEXT NOT NULL)")
        for sid, positions in sessions.items():
            offset, size, checksum = db.execute(
                "SELECT offset,length,sha256 FROM sessions WHERE sid=?", (sid,)
            ).fetchone()
            stream.seek(offset)
            raw = stream.readline(size + 2)
            if hashlib.sha256(raw).hexdigest() != checksum:
                raise ValueError(f"Source session checksum differs for {sid}")
            session = json.loads(raw)
            if session["session_id"] != sid:
                raise ValueError(f"Unexpected source session at {offset}")
            calls = session_calls(session)
            for pos, seq, rid, at, finish, n_in, n_out in positions:
                call = calls[seq]
                row = source_row(sid, call, calls, start, anchor)
                if not call.closed_mask & bit or (
                    row["source_request_id"],
                    call.start,
                    call.finish,
                    row["input_tokens"],
                    row["output_tokens"],
                ) != (rid, at, finish, n_in, n_out):
                    raise ValueError(f"Source and index disagree on {sid}/{rid}")
                del row["tokens"]
                rows[pos] = row
                staging.execute(
                    "INSERT INTO parts VALUES(?,?)",
                    (pos, json.dumps(block_spec(call.request), separators=(",", ":"))),
                )
        for pos, blocks in staging.execute("SELECT pos,blocks FROM parts ORDER BY pos"):
            row = rows[pos]
            spans, counters = token_recipe(
                json.loads(blocks), row["input_tokens"], row["id"], lengths
            )
            encoded = []
            for seed, size in spans:
                index = seed_index.get(seed)
                if index is None:
                    index = seed_index[seed] = len(seeds)
                    seeds.append(seed)
                encoded.append((index, size))
            row["token_spans"] = encoded
            row["prompt_sha256"] = hashlib.sha256(prompt_bytes(seeds, encoded)).hexdigest()
            prefix_audit.update(counters)
    ids = {row["id"]: row for row in rows}
    if len(ids) != len(rows):
        raise ValueError("Repeated source identity in interval")
    for row in rows:
        due = start + round(row["root_arrival_ms"] * MS)
        for parent, marker, delay in row["dependencies"]:
            if parent not in ids:
                raise ValueError(f"Missing predecessor {parent} for {row['id']}")
            ref = ids[parent]["source_utc_ns" if marker == "start" else "source_end_utc_ns"]
            due = max(due, ref + round(delay * MS))
        if due != row["source_utc_ns"]:
            raise ValueError(f"Source-clock reconstruction differs for {row['id']}")

    path = out / "input.json"
    with path.open("x") as target:
        json.dump(
            {
                "schema": 2,
                "token_encoding": "kvlab-shake256-v1",
                "trace_id": f"kvlab/{start}/{until}",
                "source_sha256": source_sha,
                "context_limit": limit,
                "token_seeds": seeds,
                "requests": rows,
            },
            target,
            separators=(",", ":"),
        )
        target.write("\n")
    with path.open("rb") as artifact:
        input_digest = hashlib.file_digest(artifact, "sha256").hexdigest()
    for row in rows:
        del row["token_spans"]
    window = {
        "revision": REVISION,
        "source_sha256": source_sha,
        "input_sha256": input_digest,
        "context_limit": limit,
        "source_start_ns": start,
        "source_measure_ns": measure,
        "source_end_exclusive_ns": until,
        "anchor": anchor,
        "warmup_source_requests": warm,
        "verified_session_lines": len(sessions),
        "token_dictionary_entries": len(seeds),
        "prefix_accounting_totals": dict(prefix_audit),
        "source_requests": rows,
    }
    dump(out / "window.json", window)
    return window
