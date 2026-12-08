"""Audit the single new native run and the already frozen eager journal."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

root=Path.cwd()
case=Path(sys.argv[1])
study=root/".object-replay-build/trials/kvlab-pilot-4x-tjA19Nlo"
window=study/"input-day/window.json"
on=case/"run"
base=study/"recovery-20261127/day-on"
def now(): return datetime.now().astimezone().isoformat()
def one(label,cmd):
    result=case/(label+".json")
    if result.exists(): raise FileExistsError(result)
    print(now(), "start",label,flush=True)
    with result.with_suffix(".json.partial").open("w") as out,(case/(label+".log")).open("a") as log:
        subprocess.run(["/usr/bin/time","-o",str(case/(label+".time")),"-f","%e s wall, %M KiB peak RSS, %x exit",sys.executable,*map(str,cmd)],check=True,stdout=out,stderr=log)
    json.loads(result.with_suffix(".json.partial").read_bytes())
    os.replace(result.with_suffix(".json.partial"),result)
    print(now(),"verified",label,flush=True)
def closed():
    while not (case/"run.time").is_file() or not (case/"run.time").read_text().strip(): time.sleep(30)
    if not (case/"run.time").read_text().strip().endswith(", 0 exit"):
        raise RuntimeError((case/"run.time").read_text())
    if json.loads((on/"summary.json").read_bytes())["status"]!="complete": raise ValueError("Incomplete foreground")
def audit_native():
    sys.path.insert(0,str(root/"scripts"))
    from compare_decode_pair import audit_case,measurement_window
    w,cohorts=measurement_window(window)
    aud=audit_case(w,cohorts,on,enabled=True)
    if aud["settings"]["store"].get("offload_on_evict") is not True: raise ValueError("Expected on-evict")
    print(json.dumps(aud["metrics"],indent=2))
if len(sys.argv)>2 and sys.argv[2]=="native": audit_native()
else:
    with ThreadPoolExecutor(max_workers=4) as pool:
        eager=pool.submit(one,"metrics-eager",[root/"scripts/audit_offload_policy.py",window,base])
        closed()
        jobs=[pool.submit(one,"metrics-on-evict",[root/"scripts/audit_offload_policy.py",window,on]),
              pool.submit(one,"ssd-by-source",[root/"scripts/audit_decode_submissions.py",window,on]),
              pool.submit(one,"audit",[Path(__file__),case,"native"]),eager]
        for job in jobs: job.result()
    print(now(),"all independent audits complete",flush=True)
