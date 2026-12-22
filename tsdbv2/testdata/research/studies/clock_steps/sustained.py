"""Longer continuous-write control on the existing, unmodified BDG2 quarter."""
import argparse
import gzip
import json
import os
import random
import shutil
import subprocess
from pathlib import Path
from build import HERE,REPO,STORE
from run import sha
from run_study import BATCHES,run_one,verify_pair,write_json

NAME="bdg-2016-q1"

def timing_binary(parent,cache,variant):
    overlay=json.loads((parent/"build"/variant/"overlay.json").read_bytes())
    source=(HERE/"study_test.go.in").read_text(encoding="utf-8")
    markers={
        "WriteNS, GateNS, FinalNS int64":"WriteNS, GateNS, FinalNS int64\nWriteCPU, FinalCPU int64",
        "begin := monotonicNanos()":"cpuStart := cpuNanos()\nbegin := monotonicNanos()",
        "r.WriteNS = monotonicNanos() - begin":"r.WriteNS = monotonicNanos() - begin\nr.WriteCPU=cpuNanos()-cpuStart",
        "finalizeProfile(t, db)":"cpuStart=cpuNanos()\nfinalizeProfile(t, db)",
        "r.FinalNS = monotonicNanos() - begin":"r.FinalNS = monotonicNanos() - begin\nr.FinalCPU=cpuNanos()-cpuStart",
    }
    for old,new in markers.items():
        if source.count(old)!=1:raise ValueError(f"missing timing hook {old}")
        source=source.replace(old,new)
    folder=cache/"build"/variant
    folder.mkdir(parents=True,exist_ok=True)
    timed=folder/"timed_test.go"
    timed.write_text(source,encoding="utf-8")
    overlay["Replace"][str(STORE/"step_research_study_test.go")]=str(timed)
    write_json(folder/"overlay.json",overlay)
    binary=folder/("study.exe" if os.name=="nt" else "study")
    subprocess.run(["go","test","-c","-p=1","-overlay",str(folder/"overlay.json"),"-o",str(binary),"./tsdbv2"],
                   cwd=REPO,env=dict(os.environ,GOWORK="off"),check=True)
    return binary


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cache",required=True,type=Path,help="completed primary matrix cache")
    ap.add_argument("--output",required=True,type=Path)
    args=ap.parse_args()
    parent=args.cache.resolve()
    cache=parent/"sustained"
    (cache/"jobs").mkdir(parents=True,exist_ok=True)
    panels=cache/"panels"
    panels.mkdir(exist_ok=True)
    old=REPO/"bin/audit/v2spike/_field-series-20261207/panels"
    source=old/(NAME+".bin")
    input_meta=json.loads((HERE.parent/"archive_profile/field_series.json").read_bytes())["sources"]["bdg"]["panels"][NAME]
    shared=panels/source.name
    if not shared.exists():
        try:os.link(source,shared)
        except OSError:shutil.copyfile(source,shared)
    if sha(shared)!=input_meta["panel_sha256"]:raise ValueError("quarter input changed")
    primary=json.loads((parent/"plan.json").read_bytes())
    for name,digest in primary["study_sha256"].items():
        if sha(HERE/name)!=digest:raise ValueError("primary algorithm or protocol changed")
    plan={"engine":primary["engine"],"go":primary["go"],"study_sha256":primary["study_sha256"],"driver_sha256":sha(Path(__file__)),
          "rounds":2,"panel":input_meta,"batches":list(BATCHES),"protocol":"same seals and API queries, plus process CPU time"}
    snapshot=cache/"plan.json"
    if snapshot.exists() and json.loads(snapshot.read_bytes())!=plan:raise ValueError("sustained plan changed")
    write_json(snapshot,plan)
    binaries={v:timing_binary(parent,cache,v) for v in ("stock","step")}
    evidence=[]
    for rnd in range(2):
        seq=list(enumerate(BATCHES))
        random.Random(9421+rnd).shuffle(seq)
        for index,batch in seq:
            variants=("stock","step") if (index+rnd)%2==0 else ("step","stock")
            pair=[run_one(cache,binaries[v],(rnd+1,NAME,batch,v),order) for order,v in enumerate(variants)]
            verify_pair(*pair)
            for r in pair:
                if r["Steady"]["Commits"]<40 or r["Steady"]["Merges"]<40 or r["WriteCPU"]<=0:
                    raise ValueError("insufficient steady work or missing process CPU")
            evidence.extend(pair)
            print(f"{len(evidence)//2}/20 paired sustained {batch} round {rnd+1}",flush=True)
    args.output.write_bytes(gzip.compress(json.dumps({"plan":plan,"runs":evidence},
                              separators=(",",":")).encode(),compresslevel=9,mtime=0))


if __name__=="__main__":
    main()
