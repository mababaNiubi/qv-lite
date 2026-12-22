"""One additional matched round because arrival tails differed sharply in the two frozen rounds."""
import csv
import json
from pathlib import Path
import subprocess
import tempfile
import time
from statistics import median
from build import HERE,env
from fields import sha
from resume import stats

ARMS=("ordinal","v2","budget-dual","dual","budget-ordinal")
def run():
    exe=HERE/"splitdiag.exe"
    if sha(exe)!=json.loads((HERE/"plan.json").read_text())["binary"]:raise ValueError("original executable required")
    dst=HERE/"soak-repeat.jsonl"
    done={json.loads(l)["Arm"] for l in dst.read_text().splitlines()} if dst.is_file() else set()
    for arm in ARMS:
        if arm in done:continue
        with tempfile.TemporaryDirectory(prefix="long-",dir=HERE/"_db") as db:
            cmd=[str(exe),arm,"steady","soak","512",db]
            with subprocess.Popen(cmd,env=env(),text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE) as p:
                start=time.monotonic()
                while True:
                    try:
                        out,err=p.communicate(timeout=15);break
                    except subprocess.TimeoutExpired:
                        t=time.monotonic()-start
                        with (HERE/"repeat-watch.jsonl").open("a",encoding="utf-8") as f:
                            print(json.dumps(dict(arm=arm,elapsed_s=round(t,2),**stats(p.pid))),file=f)
                        if t>=900:p.kill();p.communicate();raise TimeoutError(arm)
                if p.returncode:raise RuntimeError(err)
            x=json.loads(out)
            if x["N"]!=24576000 or x["N"]!=x["Checked"] or x["Layout"]["Rows"]!=x["N"] or len(x["Queue"])!=12:raise ValueError(arm)
            x["Rep"]=2
            with dst.open("a",encoding="utf-8") as f:print(json.dumps(x,separators=(",",":")),file=f)
            print(arm,round(x["PPS"]),x["Disk"]["Allocated"],flush=True)
def summarize():
    pairs=[x for n in ("raw.jsonl","soak-repeat.jsonl") for x in (json.loads(l) for l in (HERE/n).read_text().splitlines()) if x["Mode"]=="soak"]
    if {(x["Arm"],x["Rep"]) for x in pairs}!={(p,r) for p in ARMS for r in range(3)} or len(pairs)!=15:raise ValueError("missing round")
    rows=[]
    for x in sorted(pairs,key=lambda r:(r["Arm"],r["Rep"])):
        d=x["Disk"];z=x["Choices"]
        row=dict(arm=x["Arm"],rep=x["Rep"],points_s=x["PPS"],logical_B=d["Bytes"],allocated_B=d["Allocated"],
                 cycles_per_point=x["CyclesPerPoint"],write_B_per_point=x["WriteBytesPerPoint"],drain_ms=x["DrainMS"],
                 writer_max_lag_ms=max(0,max(q["DelayMS"] for q in x["Queue"])),
                 wal_max_B=max(v["Disk"]["WAL"] for v in x["Events"]),whole_window_max_alloc_B=max(v["Disk"]["Allocated"] for v in x["Events"]),
                 chosen=z["Chosen"],skipped=z["Skipped"])
        for k in ("LiveWindow","LiveLatest","ServiceWindow","ServiceLatest"):
            q=x[k];row.update({k+"_p99_ms":q["P99us"]/1000,k+"_max_ms":q["Maxus"]/1000,k+"_over5":q["Over5ms"],k+"_n":q["N"]})
        rows.append(row)
    with (HERE/"soak-details.csv").open("w",encoding="utf-8-sig",newline="") as f:
        w=csv.DictWriter(f,rows[0]);w.writeheader();w.writerows(rows)
if __name__=="__main__":run();summarize()
