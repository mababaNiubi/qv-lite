"""Counterbalanced, sequential comparison of a stock and a merge-only clock writer."""
import argparse
import gzip
import json
import os
import platform
import random
import subprocess
import tempfile
from pathlib import Path

from build import HERE, REPO, build
from run import disk, sha

NAMES=("hourly-strict","hourly-mixed","daily-gaps","buoy","parking")
BATCHES=("1","16","128","256","512","2048","8192","65536","var","4x512")
ROUNDS=4


def write_json(path,obj):
    path.write_text(json.dumps(obj,indent=2)+"\n",encoding="utf-8")


def run_one(cache,binary,cell,order):
    roundno,name,batch,variant=cell
    root=cache/"jobs"
    dest=root/f"{roundno}-{name}-{batch}-{variant}"
    if not dest.is_dir():
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            # Publish the whole job with its final DB only after all checks pass.
            job=Path(tmp)/"job"
            job.mkdir()
            env=dict(os.environ,GOMAXPROCS="4",QV_CLOCK_JOB=str(job),QV_CLOCK_INPUT=name,
                     QV_PROFILE_INPUT=str(cache/"panels"),QV_CLOCK_BATCH=batch)
            proc=subprocess.run([str(binary),"-test.run","^TestClockStudy$","-test.timeout","6m"],
                                env=env,cwd=REPO,capture_output=True,text=True)
            if proc.returncode!=0:
                raise RuntimeError(f"{cell}\n{proc.stdout}\n{proc.stderr}")
            result=json.loads((job/"run.json").read_bytes())
            result.update(Round=roundno,Variant=variant,Order=order,Disk=disk(job,result))
            write_json(job/"receipt.json",result)
            if job.resolve().parent!=Path(tmp).resolve() or dest.resolve().parent!=root:
                raise ValueError("study result path")
            job.rename(dest)
    record=json.loads((dest/"receipt.json").read_bytes())
    if record["Order"]!=order or record["Disk"]!=disk(dest,record):
        raise ValueError(f"changed cached result {dest}")
    return record


def verify_pair(a,b):
    for key in ("Rows","Tags","Checked","Cuts"):
        if a[key]!=b[key]:
            raise ValueError(f"{a['Name']} {a['Batch']} {key} {a[key]} != {b[key]}")
    for key in ("Signature","Parts","Frames","Groups","Runs"):
        if a["Layout"][key]!=b["Layout"][key]:
            raise ValueError(f"final {key} differs")
    for family,q in a["Queries"].items():
        for key in ("Rows","Requests"):
            if q[key]!=b["Queries"][family][key]:
                raise ValueError(f"{family} {key} differs")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cache",required=True,type=Path)
    ap.add_argument("--output",required=True,type=Path)
    args=ap.parse_args()
    cache=args.cache.resolve()
    (cache/"jobs").mkdir(parents=True,exist_ok=True)
    panels={n:json.loads((cache/"panels"/(n+".json")).read_bytes()) for n in NAMES}
    for n,meta in panels.items():
        if sha(cache/"panels"/(n+".bin"))!=meta["panel_sha256"]:
            raise ValueError(f"changed panel {n}")
    pin={"engine":subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip(),
         "go":subprocess.check_output(["go","version"],text=True).strip(),"platform":platform.platform(),
         "panels":panels,"rounds":ROUNDS,"batches":BATCHES,"gomaxprocs":4,
         "study_sha256":{p.name:sha(p) for p in sorted(HERE.iterdir())
                         if p.name in ("build.py","panels.py","run_study.py") or p.name.endswith(".go.in")}}
    pin=json.loads(json.dumps(pin))
    plan=cache/"plan.json"
    if plan.exists():
        prev=json.loads(plan.read_bytes())
        # Reusing results after a study-only commit uses the original measured engine.
        if pin["engine"]!=prev["engine"]:
            files=["tsdbv2/*.go","internal/columncodec", "go.mod","go.sum"]
            d=subprocess.run(["git","diff","--quiet",prev["engine"],pin["engine"],"--",*files],cwd=REPO)
            if d.returncode!=0:raise ValueError("engine changed")
            pin["engine"]=prev["engine"]
        if prev!=pin:raise ValueError("plan differs; choose a fresh cache for a new experiment")
    else:
        write_json(plan,pin)
    bins={v:build(cache/"build"/v,v) for v in ("stock","step")}
    subprocess.run([str(bins["step"]),"-test.run","^Test(StepBlocks|BadStepBlocks|VirtualStockLengths|ClockMergeOnly)$"],check=True)
    cells=[(n,b) for n in NAMES for b in BATCHES]
    evidence=[]
    for rnd in range(ROUNDS):
        sequence=list(enumerate(cells))
        random.Random(8983+rnd).shuffle(sequence)
        for idx,(name,batch) in sequence:
            variants=["stock","step"]
            if (idx%2) ^ (rnd in (1,2)):variants.reverse()
            pair=[run_one(cache,bins[v],(rnd+1,name,batch,v),pos) for pos,v in enumerate(variants)]
            verify_pair(*pair)
            evidence.extend(pair)
            print(f"{len(evidence)//2}/{len(cells)*ROUNDS} paired {name} {batch} round {rnd+1}",flush=True)
    payload=json.dumps({"plan":pin,"runs":evidence},separators=(",",":")).encode()
    args.output.write_bytes(gzip.compress(payload,compresslevel=9,mtime=0))


if __name__=="__main__":
    main()
