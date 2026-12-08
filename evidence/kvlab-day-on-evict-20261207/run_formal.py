"""Run one accepted trial on n15 and checkpoint its foreground progress."""
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

root = Path.cwd()
case = Path(sys.argv[1])
run = case / "run"
study = root / ".object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo"
inp, window = [study/"input-day"/name for name in ("input.json", "window.json")]
baseline = study/"recovery-20261127/day-on"
def read(path): return json.loads(path.read_bytes())
def digest(path):
    with path.open("rb") as stream: return hashlib.file_digest(stream, "sha256").hexdigest()
def stamp(): return datetime.now().astimezone().isoformat()
def write(path,data):
    tmp=path.with_suffix(".partial")
    tmp.write_text(json.dumps(data,ensure_ascii=False,indent=2)+"\n")
    os.replace(tmp,path)
def note(event,**fields):
    with (case/"stages.jsonl").open("a") as out: print(json.dumps(dict(time=stamp(),event=event,**fields)),file=out,flush=True)

assert digest(inp)=="c3e6327ebf0eadf8ac50751988945215608de3dc167e55b969553b9a5f740c8e"
assert digest(window)=="08fd46b6fad80b1b2602e063873de3b9d9c15c6facb29e9c941aaa1e6b13a483"
assert re.search(r"[0-9]+ passed", (case/"tests.log").read_text()) and " failed" not in (case/"tests.log").read_text()
samples={}
for d in sorted((case/"pytest-gates").glob("test_decode_on_evict_returns_a[0-9]*/run")):
    result=read(d/"summary.json"); tag="pressure" if result["counts"].get("get_disk") else "no-pressure"
    samples[tag]=dict(directory=str(d),counts=result["counts"],bytes=result["bytes"],
                      driver=read(d/"launch.json")["native_master"]["executable_sha256"],events_sha256=digest(d/"events.jsonl"))
assert set(samples)=={"pressure","no-pressure"}
assert samples["no-pressure"]["counts"].get("disk_write_submit",0)==0 and samples["pressure"]["counts"]["disk_publish"]>0
write(case/"gates.json",samples)
assert not run.exists() and not (case/"run.time").exists()
meta=read(window); warm=meta["warmup_source_requests"]; rows=meta["source_requests"]
ids={r["id"].encode():i for i,r in enumerate(rows)}
assert (warm,len(rows),meta["anchor"])==(6285,14216,"ad41e11b-8bdf-41b4-b3f4-0c7120f97c7b/1973443")
cmd=["/usr/bin/time","-o",str(case/"run.time"),"-f","%e s wall, %M KiB peak RSS, %x exit",
     sys.executable,"-m","kv_ssd_sim","simulate",str(inp),"--profile","reference-context","--volume-service","4x",
     "--save-decode-cache","--offload-on-evict","--data-root","/data/yzh","--min-free-gib","300","--output",str(run)]
def verify_launch():
    src=read(run/"launch.json"); orig=read(baseline/"launch.json"); build=read(case/"build/build.json")
    assert src["native_master"]==build and digest(case/"build/master")==build["executable_sha256"]
    assert all(s["driver"]==build["executable_sha256"] for s in samples.values())
    for name in ("profile","num_blocks","max_model_len","scheduler","compute_calibration","geometry_sha256","compiled_inputs","logical_volume","host_copy_model","root_offsets_s","clock","service_model","store"):
        a,b=orig.get(name),src.get(name)
        if name=="compiled_inputs": assert [x["sha256"] for x in a]==[x["sha256"] for x in b]
        elif name=="service_model": assert b==a.replace("eager offload","on-evict offload")
        elif name=="store": assert b==dict(a,offload_on_evict=True)
        elif name=="clock": assert {k:v for k,v in a.items() if k!="final_boundary"}=={k:v for k,v in b.items() if k!="final_boundary"}
        else: assert a==b,name
    assert src["scheduler"]["save_decode_cache"] and src["scheduler"]["prefix_cache_retention_interval"]==1536
    assert src["offload_policy"]==dict(enable_offload=True,offload_on_evict=True,offload_force_evict=False,promotion_on_hit=False,offloading_queue_limit=50000,offload_cap_ratio=.5,bucket_eviction="FIFO",flush_partial_buckets=True)
    place=read(run/"output-storage.json")
    assert Path(place["events_path"])==(run/"events.jsonl").resolve() and place["required_free_gib"]==300
    assert place["filesystem_device"]==Path("/data").stat().st_dev
    write(case/"launch-checked.json",dict(time=stamp(),launch_sha256=digest(run/"launch.json"),baseline_sha256=digest(baseline/"launch.json"),build_sha256=build["executable_sha256"],storage=place))

pat=re.compile(rb'"event": "request_finished", "request": "([^"]+)"')
def monitor(proc):
    offset=0; finished=set(); warm_done=0; last_size=0
    with (run/"events.jsonl").open("rb") as raw:
        while True:
            size=os.fstat(raw.fileno()).st_size
            while offset<size:
                data=raw.read(min(8*1024**2,size-offset))
                end=data.rfind(b"\n")+1
                if not end and len(data)==8*1024**2:
                    raw.seek(offset)
                    data=raw.readline()
                    end=len(data) if data.endswith(b"\n") else 0
                if not end:
                    raw.seek(offset); break
                for match in pat.finditer(data,0,end):
                    idx=ids[match[1]]
                    if idx in finished: raise RuntimeError("Duplicate request completion")
                    finished.add(idx); warm_done+=idx<warm
                offset+=end
                if end<len(data): raw.seek(offset)
            write(case/"progress.json",dict(stamp=stamp(),warm_finished=warm_done,warm_expected=warm,
                  measurement_finished=len(finished)-warm_done,measurement_expected=len(rows)-warm,
                  raw_bytes=size,new_bytes=size-last_size,offset=offset,phase="foreground" if len(finished)<len(rows) else "postprocessing"))
            if len(finished)==len(rows): note("all_requests_finished",raw_bytes=size); return
            if proc.poll() is not None: raise RuntimeError("Trial exited before all request completions")
            time.sleep(60);last_size=size
with (case/"run.log").open("x") as log:
    process=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
    note("formal_started",pid=process.pid,argv=cmd)
    # Manifest errors invalidate this single attempt. Stop its own process group only.
    while not (run/"launch.json").exists():
        if process.poll() is not None: raise RuntimeError("Trial exited before recording launch")
        time.sleep(3)
    try: verify_launch()
    except BaseException:
        if process.poll() is None:
            import signal
            os.killpg(process.pid,signal.SIGTERM)
        raise
    note("launch_verified")
    try: monitor(process)
    except Exception as error: note("progress_reader_error",reason=repr(error))
    if process.wait()!=0: raise RuntimeError((case/"run.time").read_text())
assert read(run/"summary.json")["status"]=="complete"
note("formal_complete",timing=(case/"run.time").read_text().strip())
state=read(case/"progress.json") if (case/"progress.json").exists() else {}; state.update(phase="native_complete",stamp=stamp(),raw_bytes=(run/"events.jsonl").stat().st_size)
write(case/"progress.json",state)
