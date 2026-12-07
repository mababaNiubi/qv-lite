"""Attribute outer frame differences using already measured archives."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from build import HERE,REPO,STORE
from run_study import NAMES,write_json

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cache",required=True,type=Path)
    ap.add_argument("--output",required=True,type=Path)
    args=ap.parse_args()
    cache=args.cache.resolve()
    result={}
    with tempfile.TemporaryDirectory(prefix="qv-clock-frames-") as tmp:
        stage=Path(tmp)
        overlay=json.loads((cache/"build/step/overlay.json").read_bytes())
        overlay["Replace"][str(STORE/"step_frame_evidence_test.go")]=str(HERE/"explain/frame_test.go")
        write_json(stage/"overlay.json",overlay)
        binary=stage/("evidence.exe" if os.name=="nt" else "evidence")
        subprocess.run(["go","test","-c","-p=1","-overlay",str(stage/"overlay.json"),"-o",str(binary),"./tsdbv2"],cwd=REPO,check=True)
        archives={n:cache/"jobs" for n in NAMES}
        archives["room-jitter"]=cache/"jitter/jobs"
        if (cache/"sustained/jobs/1-bdg-2016-q1-512-step/receipt.json").exists():
            archives["bdg-2016-q1"]=cache/"sustained/jobs"
        for name,inputs in archives.items():
            job=stage/name
            job.mkdir()
            for v in ("stock","step"):
                shutil.copytree(inputs/f"1-{name}-512-{v}"/"db",job/v)
            subprocess.run([str(binary),"-test.run","^TestClockFrameEvidence$"],cwd=REPO,check=True,
                           env=dict(os.environ,QV_CLOCK_EXPLAIN=str(job),GOMAXPROCS="4"))
            data=json.loads((job/"frames.json").read_bytes())
            def ordered(v):
                return sorted(data[v],key=lambda f:(f["PID"],f["Frame"]))
            output={"frames":0,"switched_level":0,"default_to_fast":0,"stock_bytes":0,"step_bytes":0,
                    "step_at_stock_levels":0,"larger_at_stock_level":0,"smaller_at_stock_level":0,
                    "both_stock_default":0,"both_step_default":0}
            for a,b in zip(ordered("stock"),ordered("step"),strict=True):
                if (a["PID"],a["Frame"])!=(b["PID"],b["Frame"]):raise ValueError("unaligned frame")
                counter=b["AtFast"] if a["Fast"] else b["AtDefault"]
                output["frames"]+=1
                output["switched_level"]+=a["Fast"]!=b["Fast"]
                output["default_to_fast"]+=not a["Fast"] and b["Fast"]
                output["stock_bytes"]+=a["Stored"]
                output["step_bytes"]+=b["Stored"]
                output["step_at_stock_levels"]+=counter
                output["larger_at_stock_level"]+=counter>a["Stored"]
                output["smaller_at_stock_level"]+=counter<a["Stored"]
                output["both_stock_default"]+=a["AtDefault"]
                output["both_step_default"]+=b["AtDefault"]
            output["choice_counts"]=json.loads((job/"choices.json").read_bytes())
            receipt=json.loads((inputs/f"1-{name}-512-step"/"receipt.json").read_bytes())
            counts=receipt["Layout"]["Vectors"]
            if sum(output["choice_counts"].values())!=sum(counts) or output["choice_counts"].get("exceptions",0)!=counts[3]:
                raise ValueError("offline choices disagree with the measured final archive")
            result[name]=output
    write_json(args.output,result)


if __name__=="__main__":
    main()
