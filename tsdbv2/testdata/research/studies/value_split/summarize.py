"""Validate the complete experimental matrix; report paired wall time and whole-file sizes."""
import csv
import json
from collections import Counter,defaultdict
from statistics import median
from build import HERE
from run import schedule,WIDTHS
from fields import SPECS,sha

def write_csv(name,rows):
    with (HERE/name).open("w",encoding="utf-8-sig",newline="") as f:
        w=csv.DictWriter(f,rows[0]);w.writeheader();w.writerows(rows)
def metrics(x):
    d=x["Disk"];c=x["Choices"]
    return dict(pps=x["PPS"],cycles=x["CyclesPerPoint"],write_B_per_point=x["WriteBytesPerPoint"],
                submit_ms=x["SubmitMS"],drain_ms=x["DrainMS"],whole_B=d["Bytes"],allocated_B=d["Allocated"],
                qvp_B=d["Data"],wal_B=d["WAL"],other_B=d["Other"],files=d["Files"],scan_ms=x["ScanMS"],
                range_p99_us=x["Window"]["P99us"],latest_p99_us=x["Latest"]["P99us"],
                window_expanded_B=x["WindowExpanded"],live_range_p99_us=x["LiveWindow"]["P99us"],
                live_latest_p99_us=x["LiveLatest"]["P99us"],parts=x["Stats"]["PartsWritten"],merges=x["Stats"]["Merges"],
                tested=c["Trials"],chosen=c["Chosen"],skipped=c["Skipped"])
def summarize():
    manifest=json.loads((HERE/"inputs.json").read_text())
    raw=[json.loads(l) for l in (HERE/"raw.jsonl").read_text().splitlines()]
    base_runs=len(raw)
    expect={(*k,p) for k,arms in schedule().items() for p in arms}
    panel_rows=0
    if (HERE/"panel-raw.jsonl").exists():
        from panels import cases
        panels=json.loads((HERE/"panel-inputs.json").read_text())
        manifest={**manifest,**panels}
        panel_rows=sum(p["rows"] for p in panels.values())
        raw.extend(json.loads(l) for l in (HERE/"panel-raw.jsonl").read_text().splitlines())
        expect.update((*k,p) for k,arms in cases().items() for p in arms)
    got={(x["Mode"],x["Data"],x["Batch"],x["Rep"],x["Arm"]) for x in raw}
    if expect!=got or len(got)!=len(raw):raise ValueError(f"missing {len(expect-got)}, extra {len(got-expect)}")
    groups=defaultdict(dict); archived=[];phase=[];tails=[];layouts=[];windows=[]
    samples=0
    for x in raw:
        mode,data,b,arm=x["Mode"],x["Data"],x["Batch"],x["Arm"]
        g=(mode,data,b,arm);groups[g][x["Rep"]]=x
        layout=x["Layout"];disk=x["Disk"];choices=x["Choices"]
        if x["N"]!=x["Checked"] or layout["Rows"]!=x["N"]:raise ValueError("unverified archive")
        samples+=x["Checked"]
        if data in manifest and x["N"]!=manifest[data]["rows"]:raise ValueError(data)
        if disk["Bytes"]!=sum(disk[k] for k in ("Data","WAL","Temp","Other")):raise ValueError("footprint mismatch")
        if choices["ChosenBytes"]>choices["PlainBytes"] or choices["Chosen"]>choices["Trials"]:raise ValueError("extent comparison")
        if mode=="capacity" and arm=="v2" and (layout["Dual"] or layout["Ordinal"]):raise ValueError("baseline layout")
        if x["Rep"]==0 and b==512:
            layouts.append(dict(mode=mode,field=data,arm=arm,**layout,**choices))
        for item in x["ClosedFiles"] or []:
            archived.append(dict(mode=mode,field=data,arm=arm,batch=b,rep=x["Rep"],**item))
        events=defaultdict(list)
        for item in x["Events"] or []:
            ev,z=item["Event"],item["Disk"]
            if z["Bytes"]!=z["WAL"]+z["Other"]+z["Data"]+z["Temp"]:raise ValueError(ev)
            events[ev].append(z);events["allObserved"].append(z)
        for ev,vals in events.items():
            phase.append(dict(mode=mode,field=data,arm=arm,batch=b,rep=x["Rep"],event=ev,observations=len(vals),
                max_B=max(z["Bytes"] for z in vals),max_allocated_B=max(z["Allocated"] for z in vals),
                max_WAL_B=max(z["WAL"] for z in vals),max_temp_B=max(z["Temp"] for z in vals),
                max_files=max(z["Files"] for z in vals),last_B=vals[-1]["Bytes"],last_allocated_B=vals[-1]["Allocated"]))
        for j,z in enumerate(x["Queue"] or []):
            snap=[i["Disk"] for i in x["Events"] or [] if i["Event"]=="liveWindow"]
            d0=snap[j] if len(snap)>j else {}
            windows.append(dict(mode=mode,field=data,arm=arm,batch=b,rep=x["Rep"],**z,
                                whole_B=d0.get("Bytes",""),allocated_B=d0.get("Allocated",""),wal_B=d0.get("WAL","")))
    cells=[]
    for (mode,data,b,arm),entries in sorted(groups.items()):
        base=groups[mode,data,b,"v2"]
        ids=sorted(base.keys() & entries.keys())
        a=[metrics(entries[i]) for i in ids];ref=[metrics(base[i]) for i in ids]
        row=dict(mode=mode,field=data,batch=b,arm=arm,reps=len(ids),rows=entries[ids[0]]["N"])
        for name in a[0]:
            row[name]=round(median(v[name] for v in a),6)
        for name in ("pps","cycles","write_B_per_point","whole_B","allocated_B","scan_ms","range_p99_us","live_latest_p99_us","live_range_p99_us"):
            changes=[100*(v[name]/u[name]-1) for v,u in zip(a,ref) if u[name]]
            row[name+"_paired_pct"]=round(median(changes),4) if changes else ""
        cells.append(row)
        for query in ("Window","Latest","FirstLatest","LiveWindow","LiveLatest","ServiceWindow","ServiceLatest"):
            qs=[x[query] for x in entries.values() if x[query]["N"]]
            if qs:tails.append(dict(mode=mode,field=data,batch=b,arm=arm,query=query,reps=len(qs),samples=sum(q["N"] for q in qs),
                                    p50_us=median(q["P50us"] for q in qs),p99_us=median(q["P99us"] for q in qs),
                                    max_us=max(q["Maxus"] for q in qs),over5ms=sum(q["Over5ms"] for q in qs)))
    write_csv("cells.csv",cells);write_csv("tails.csv",tails);write_csv("stages.csv",phase);write_csv("layout.csv",layouts)
    write_csv("files.csv",archived);write_csv("windows.csv",windows)
    out=dict(trials=len(raw),core_trials=base_runs,panel_trials=len(raw)-base_runs,cells=len(cells),
             scanned_rows=samples,counts=dict(Counter(x["Mode"] for x in raw)),
             heldout=sum(m["rows"] for m in manifest.values())-panel_rows,panel_rows=panel_rows,
             inputs=sha(HERE/"inputs.json"),raw=sha(HERE/"raw.jsonl"))
    (HERE/"summary.json").write_text(json.dumps(out,indent=2),encoding="utf-8")
    print(out,flush=True)
if __name__=="__main__":summarize()
