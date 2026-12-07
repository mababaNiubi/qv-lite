"""Replicate allocation peaks and isolate the cost of storing the exception tail raw."""
from collections import defaultdict
import csv
import json
from pathlib import Path
import random
import shutil
import subprocess
import tempfile
from statistics import median
from build import HERE,SRC,env
from fields import SPECS,sha
from panels import NAMES
from run import ALL

# Repeat the same stage checkpoints; vary only process/order. The ablation fixes row membership.
def extra_cases():
    g={}
    for name in ("air","spill","building-all","buoy-bundle"):
        for r in (1,2):g["peak","audit",name,512,r]=ALL
    for name in ("spill","building-all"):
        for r in (1,2):g["peak","pin",name,512,r]=ALL
    arms=("v2","ordinal","dual","ordinal-qvc","dual-qvc")
    for name in (*SPECS,*NAMES,"sparse","two-rate","independent"):
        for r in range(3):g["ablation","capacity",name,512,r]=arms
    for name in ("air","building-all","buoy-bundle"):
        for width in (1,65536,0):
            for r in range(2):g["ablation","capacity",name,width,r]=arms
    for name in NAMES:
        for r in range(2):g["ablation","merge",name,512,r]=arms
    return g
def freeze():
    z=dict(panel=sha(HERE/"panel-freeze.json"),script=sha(HERE/"extra.py"),exception=sha(HERE/"exception_stream.go.in"),
           cases=[[*k,v] for k,v in extra_cases().items()])
    path=HERE/"extra-freeze.json"
    if path.exists() and json.loads(path.read_text())!=json.loads(json.dumps(z)):raise ValueError("follow-up changed")
    path.write_text(json.dumps(z,separators=(",",":")),encoding="utf-8")
def build():
    tmp=HERE/"_extra";tmp.mkdir(exist_ok=True)
    mapping={}
    def patch(name,edits):
        src=SRC/"tsdbv2"/name
        s=src.read_text(encoding="utf-8")
        for old,new in edits:
            if s.count(old)!=1:raise ValueError((name,old))
            s=s.replace(old,new)
        dest=tmp/name;dest.write_text(s,encoding="utf-8")
        mapping[str(src)]=str(dest)
    patch("split_write.go",[("type splitWriter struct {","type splitWriter struct {\nsecondary []float64"),
          ("out := append(g.vals, b.layout)","out := append(g.vals,b.layout+2)"),
          ("for _, i := range b.pos {\n\t\tout = binary.LittleEndian.AppendUint64(out, math.Float64bits(values[i]))\n\t}",
           "out,err=g.appendSecondary(out,values)\nif err!=nil{return 0,0,err}")])
    patch("split_read.go",[("type splitReader struct {","type splitReader struct {\nsecondary []float64"),
          ("n := r.rows","encoded:=kind==ordinalColumn+2 || kind==clockColumn+2\nif encoded{kind-=2}\nn := r.rows"),
          ("if err != nil || len(p) <= 8*k {\n\t\treturn errCorrupt\n\t}\n\tend := len(p) - 8*k\n\tz.main, err = decodeValueColumn(p[:end], n-k, z.main)",
           "if err!=nil{return err};main,tail,err:=z.separateStreams(p,k,encoded);if err!=nil{return err};z.main,err=decodeValueColumn(main,n-k,z.main)"),
          ("\ttail := p[end:]\n",""),
          ("s.val[i] = math.Float64frombits(binary.LittleEndian.Uint64(tail[b*8:]))",
           "if encoded {s.val[i]=z.secondary[b]} else {s.val[i] = math.Float64frombits(binary.LittleEndian.Uint64(tail[b*8:]))}")])
    patch("rowgroup_reader.go",[("run.values[0] == ordinalColumn || run.values[0] == clockColumn",
                                "run.values[0] >= ordinalColumn && run.values[0] <= clockColumn+2")])
    patch("research.go",[("kind := run.values[0]","kind := run.values[0]\nif kind==ordinalColumn+2||kind==clockColumn+2{kind-=2}")])
    patch("part_writer.go",[("header[4] = 6","header[4] = 7")])
    patch("part_format.go",[("h[4] > 6","h[4] > 7")])
    patch("split_test.go",[("run.values[0] != mode","run.values[0] != mode+2")])
    mapping[str(SRC/"tsdbv2/exception_stream.go")]=str(HERE/"exception_stream.go.in")
    overlay=tmp/"overlay.json";overlay.write_text(json.dumps({"Replace":mapping}),encoding="utf-8")
    proc=subprocess.run(["go","test","-count=1","-overlay",str(overlay),"-run","^TestResearch","-v","./tsdbv2"],
                        cwd=SRC,env=env(),stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    (HERE/"exception-tests.txt").write_bytes(proc.stdout);proc.check_returncode()
    subprocess.run(["go","build","-overlay",str(overlay),"-o",str(HERE/"exceptiondiag.exe"),"./tsdbv2/testdata/paneldiag"],cwd=SRC,env=env(),check=True)
def run():
    freeze()
    build()
    plan=extra_cases()
    fields={**json.loads((HERE/"inputs.json").read_text()),**json.loads((HERE/"panel-inputs.json").read_text())}
    ev=dict(env(),QV_SPLIT_FIELDS=str(HERE/"_fields"),QV_PANEL_FIELDS=str(HERE/"_panels"))
    raw=HERE/"extra-raw.jsonl";seen=set()
    lock=dict(freeze=sha(HERE/"extra-freeze.json"),engines={n:sha(HERE/n) for n in ("splitdiag.exe","paneldiag.exe","exceptiondiag.exe")})
    path=HERE/"extra-plan.json"
    if path.exists() and json.loads(path.read_text())!=lock:raise ValueError("follow-up binary changed")
    path.write_text(json.dumps(lock,indent=2))
    if raw.exists():
        for l in raw.read_text().splitlines():
            x=json.loads(l);seen.add((x["Study"],x["Mode"],x["Data"],x["Batch"],x["Rep"],x["Arm"]))
    cases=list(plan);random.Random(49204).shuffle(cases)
    with raw.open("a",encoding="utf-8",buffering=1) as log:
        for study,mode,s,b,rep in cases:
            arms=list(plan[study,mode,s,b,rep])
            random.Random(sum(map(ord,study+mode+s))+b).shuffle(arms)
            if rep%2:arms.reverse()
            for arm in arms:
                key=(study,mode,s,b,rep,arm)
                if key in seen:continue
                engine="exceptiondiag.exe" if arm.endswith("-qvc") else ("paneldiag.exe" if s in NAMES else "splitdiag.exe")
                with tempfile.TemporaryDirectory(prefix="extra-",dir=HERE/"_db") as db:
                    proc=subprocess.run([str(HERE/engine),arm.removesuffix("-qvc"),s,mode,str(b),db],env=ev,timeout=240,capture_output=True,text=True)
                    if proc.returncode:raise RuntimeError(str(key)+"\n"+proc.stderr)
                    x=json.loads(proc.stdout)
                    if x["Checked"]!=x["N"] or x["N"]!=fields.get(s,{}).get("rows",x["N"]):raise ValueError(key)
                    x.update(Study=study,Arm=arm,Rep=rep)
                    log.write(json.dumps(x,separators=(",",":"))+"\n");seen.add(key)
                    if len(seen)%60==0:print("follow-up",len(seen),flush=True)
    print("follow-up complete",len(seen),flush=True)
def summarize_extra():
    expect={(*k,a) for k,arms in extra_cases().items() for a in arms}
    ex=[json.loads(l) for l in (HERE/"extra-raw.jsonl").read_text().splitlines()]
    if len(ex)!=len(expect) or {(x["Study"],x["Mode"],x["Data"],x["Batch"],x["Rep"],x["Arm"]) for x in ex}!=expect:raise ValueError("follow-up coverage")
    base=[json.loads(l) for name in ("raw.jsonl","panel-raw.jsonl") for l in (HERE/name).read_text().splitlines()]
    g=defaultdict(list)
    for x in ex:
        if x["Study"]=="peak":g[x["Mode"],x["Data"],x["Arm"]].append(x)
    for x in base:
        key=x["Mode"],x["Data"],x["Arm"]
        if x["Batch"]==512 and key in g:g[key].append(x)
    peaks=[]
    for (mode,s,arm),entries in sorted(g.items()):
        if len(entries)!=3:raise ValueError("expected three inventories")
        row=dict(mode=mode,data=s,arm=arm,reps=3)
        for out,k in (("peak_alloc","Allocated"),("peak_size","Bytes"),("temp","Temp"),("wal","WAL")):
            vs=[max(y["Disk"][k] for y in x["Events"]) for x in entries]
            row.update({out+"_min":min(vs),out+"_median":median(vs),out+"_max":max(vs)})
        peaks.append(row)
    g=defaultdict(dict)
    for x in ex:
        if x["Study"]=="ablation":g[x["Mode"],x["Data"],x["Batch"],x["Arm"]][x["Rep"]]=x
    ab=[]
    for (mode,s,b,arm),rr in sorted(g.items()):
        ref=g[mode,s,b,"v2"]
        row=dict(mode=mode,data=s,batch=b,arm=arm,reps=len(rr))
        for key,calc in (("bytes",lambda x:x["Disk"]["Bytes"]),("allocated",lambda x:x["Disk"]["Allocated"]),
                         ("qvp",lambda x:x["Disk"]["Data"]),("pps",lambda x:x["PPS"]),("cycles",lambda x:x["CyclesPerPoint"]),
                         ("scan_ms",lambda x:x["ScanMS"]),("p99_us",lambda x:x["Window"]["P99us"])):
            row[key]=median(calc(x) for x in rr.values())
            row[key+"_paired_pct"]=median((calc(x)/calc(ref[i])-1)*100 for i,x in rr.items() if calc(ref[i]))
        ab.append(row)
    for name,table in (("peak-ranges.csv",peaks),("ablation.csv",ab)):
        with (HERE/name).open("w",encoding="utf-8-sig",newline="") as f:
            w=csv.DictWriter(f,table[0]);w.writeheader();w.writerows(table)
    print("follow-up checked",len(ex),sum(x["Checked"] for x in ex))
if __name__=="__main__":
    import sys
    if sys.argv[1:]==["freeze"]:freeze()
    else:run();summarize_extra()
