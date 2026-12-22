"""Serial, seeded, paired Windows database replays. Each trial creates a fresh DB."""
import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import tempfile
import time

from build import HERE,env
from fields import SPECS,sha

WIDTHS=(1,16,128,256,512,2047,2048,2049,8192,65536,100000,0)
DIRECT=("v2","ordinal","dual")
ALL=DIRECT+("cold-ordinal","cold-dual")
def schedule():
    jobs={}
    def add(mode,shapes,widths,rounds,arms):
        for s in shapes:
            for b in widths:
                for r in range(rounds):
                    item=jobs.setdefault((mode,s,b,r),[])
                    item.extend(a for a in arms if a not in item)
    real=tuple(SPECS)
    add("capacity",real,WIDTHS,3,DIRECT)
    add("capacity",real,(512,),6,DIRECT)
    add("capacity",("sparse","two-rate","regime","aligned","independent","ulp-ramp","wide"),(1,512,65536,0),3,DIRECT)
    add("merge",real+("sparse","two-rate","regime","aligned","independent","ulp-ramp"),(512,),3,ALL)
    add("merge",("sparse","two-rate"),(1,65536,0),2,ALL)
    add("audit",real+("sparse","two-rate","regime","aligned","independent","spill"),(512,),1,ALL)
    add("pin",("two-rate","spill"),(512,),1,ALL)
    add("writers4",("sparse","independent"),(1,16,128,256,512,2048,8192,65536,0),2,DIRECT)
    add("live",("steady",),(1,512,65536,0),2,ALL)
    add("live",("steady",),(512,),3,ALL)
    add("live-audit",("steady",),(512,),1,ALL)
    add("live",("steady",),(512,65536),3,("v2","budget-ordinal","budget-dual"))
    add("live-audit",("steady",),(512,),1,("budget-ordinal","budget-dual"))
    add("soak",("steady",),(512,),2,("v2","ordinal","dual","budget-ordinal","budget-dual"))
    return jobs
def freeze():
    paths=[HERE/n for n in ("build.py","fields.py","run.py","research.go.in","split_write.go.in","split_read.go.in","split_test.go.in")]
    paths+=sorted((HERE/"driver").glob("*.go"))
    x={p.relative_to(HERE).as_posix():sha(p) for p in paths}
    x["schedule"]=hashlib.sha256(repr(schedule()).encode()).hexdigest()
    target=HERE/"freeze.json"
    if target.exists() and json.loads(target.read_text())!=x:raise ValueError("frozen protocol differs")
    target.write_text(json.dumps(x,indent=2),encoding="utf-8")
def run(smoke):
    freeze()
    inputs=json.loads((HERE/"inputs.json").read_text())
    for s,x in inputs.items():
        if sha(HERE/"_fields"/(s+".bin"))!=x["data_sha"]:raise ValueError(s)
    exe=HERE/"splitdiag.exe"
    ev=dict(env(),QV_SPLIT_FIELDS=str(HERE/"_fields"))
    groups=schedule() if not smoke else {("capacity","sparse",512,0):list(DIRECT),("audit","two-rate",512,0):list(ALL),
                                         ("capacity","room6",512,0):list(DIRECT),("pin","regime",512,0):["cold-dual"]}
    work=HERE/"_db";work.mkdir(exist_ok=True)
    raw=HERE/("smoke.jsonl" if smoke else "raw.jsonl")
    manifest=HERE/("smoke-plan.json" if smoke else "plan.json")
    lock=dict(binary=sha(exe),inputs=sha(HERE/"inputs.json"),protocol=sha(HERE/"freeze.json"),cells=[[*k,v] for k,v in groups.items()])
    if manifest.exists() and json.loads(manifest.read_text())!=lock:raise ValueError("attempted incompatible resume")
    manifest.write_text(json.dumps(lock,separators=(",",":")),encoding="utf-8")
    done=set()
    if raw.exists():
        for l in raw.read_text().splitlines():
            x=json.loads(l);done.add((x["Mode"],x["Data"],x["Batch"],x["Rep"],x["Arm"]))
    cases=list(groups)
    random.Random(87041).shuffle(cases)
    cases.sort(key=lambda k:0 if k[2]==512 and k[3]==0 else 1)
    total=sum(len(a) for a in groups.values());start=time.monotonic()
    with raw.open("a",encoding="utf-8",buffering=1) as log:
        for key in cases:
            mode,shape,b,rep=key
            arms=groups[key].copy()
            seed=sum(map(ord,mode+"/"+shape))+b
            random.Random(seed).shuffle(arms)
            if rep%2:arms.reverse()
            shift=(rep//2)%len(arms)
            for arm in arms[shift:]+arms[:shift]:
                if (*key,arm) in done:continue
                with tempfile.TemporaryDirectory(prefix="db-",dir=work) as folder:
                    cmd=[str(exe),arm,shape,mode,str(b),folder]
                    proc=subprocess.run(cmd,capture_output=True,text=True,env=ev,timeout=240)
                    if proc.returncode:raise RuntimeError(str(cmd)+"\n"+proc.stderr+proc.stdout)
                    x=json.loads(proc.stdout)
                    expected=inputs.get(shape,{}).get("rows",x["N"])
                    if x["Checked"]!=x["N"] or x["Checked"]!=expected or x["CyclesPerPoint"]<=0:raise ValueError(key)
                    if mode in ("merge","audit","pin") and x["Stats"]["Merges"]<1:raise ValueError("no merge "+str(key))
                    if mode.startswith("live") and (x["Stats"]["Merges"]<1 or len(x["Queue"])<8 or not x["LiveLatest"]["N"]):raise ValueError("incomplete live case")
                    if x["ClosedFiles"] and sum(v["Allocated"] for v in x["ClosedFiles"])!=x["Disk"]["Allocated"]:raise ValueError("allocated file accounting")
                    x["Rep"]=rep
                    log.write(json.dumps(x,separators=(",",":"))+"\n")
                    done.add((*key,arm))
                    if len(done)%50==0 or len(done)==total:print(len(done),"/",total,mode,shape,round(time.monotonic()-start,1),flush=True)
if __name__=="__main__":
    ap=argparse.ArgumentParser();ap.add_argument("--freeze",action="store_true");ap.add_argument("--smoke",action="store_true")
    a=ap.parse_args()
    if a.freeze:freeze()
    else:run(a.smoke)
