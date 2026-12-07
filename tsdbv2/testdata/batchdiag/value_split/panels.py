"""Direct whole-database comparison for real multi-sensor tables with native timestamps."""
import argparse
import calendar
from collections import Counter
import csv
import datetime
import json
import math
import os
from pathlib import Path
import random
import shutil
import struct
import subprocess
import sys
import tempfile
import urllib.request

from build import HERE,SRC,env
from fields import CACHE,SPECS,sha,source
from run import WIDTHS,DIRECT,ALL

NAMES=("building-all","buoy-bundle","all-five")
BUOY="https://dods.ndbc.noaa.gov/thredds/fileServer/data/stdmet/46026/46026h2022.nc"
BUOY_FIELDS=("air_temperature","sea_surface_temperature","wind_spd","gust","air_pressure","wave_height")
def table(name,names,rows,source_info):
    rows.sort(key=lambda x:(x[0],x[1]))
    counts=Counter(i for _,i,_ in rows)
    active=[i for i in range(len(names)) if counts[i]>=4]
    ids={v:i for i,v in enumerate(active)}
    path=HERE/"_panels"/(name+".bin")
    kept=sum(counts[i] for i in active)
    with path.open("wb") as out:
        out.write(struct.pack("<4sIQ",b"PAN1",len(active),kept))
        for i in active:
            tag=names[i].encode()
            out.write(struct.pack("<H",len(tag))+tag)
        last=[-1]*len(active)
        for ts,i,word in rows:
            if i in ids:
                if ts<=last[ids[i]]:raise ValueError("unordered within source")
                last[ids[i]]=ts
                out.write(struct.pack("<qIQ",ts,ids[i],word))
    return dict(rows=kept,series={names[i]:counts[i] for i in active},omitted=[n for n in names if n not in [names[i] for i in active]],
                first_ns=rows[0][0],last_ns=rows[-1][0],data_sha=sha(path),sources=source_info)
def ns(s):return calendar.timegm(datetime.datetime.fromisoformat(s).timetuple())*10**9
def word(x):return struct.unpack("<Q",struct.pack("<d",float(x)))[0]
def prepare():
    panel=HERE/"_panels";panel.mkdir(exist_ok=True)
    meta={}
    fields=[v+str(i) for i in range(1,10) for v in ("T","RH_")]
    p=source("energydata_complete.csv")
    rows=[]
    with p.open(encoding="utf-8-sig",newline="") as f:
        for row in csv.DictReader(f):
            t=ns(row["date"])
            rows.extend((t,i,word(row[col])) for i,col in enumerate(fields) if row[col].strip() not in ("","?","NaN"))
    meta["building-all"]=table("building-all",fields,rows,{"file":p.name,"sha256":sha(p)})
    p=HERE/"_sources/46026h2022.nc"
    if not p.exists():
        p.parent.mkdir(exist_ok=True)
        urls=(BUOY,BUOY.replace("dods.ndbc.noaa.gov","www.ndbc.noaa.gov"))
        for url in urls:
            try:
                with urllib.request.urlopen(url,timeout=45) as resp:body=resp.read()
                if body[:3] not in (b"CDF",b"\x89HD"):raise ValueError("not netCDF")
                p.write_bytes(body);break
            except (ValueError,OSError) as e:print(url,e,flush=True)
        if not p.exists():raise RuntimeError(BUOY)
    sys.path.insert(0,str(CACHE/"python-netcdf"))
    import netCDF4
    rows=[]
    with netCDF4.Dataset(p) as f:
        timevar=f.variables["time"]
        dates=netCDF4.num2date(timevar[:],timevar.units,calendar=getattr(timevar,"calendar","standard"))
        times=[ns(t.strftime("%Y-%m-%d %H:%M:%S")) for t in dates]
        for i,col in enumerate(BUOY_FIELDS):
            if col not in f.variables:continue
            vals=f.variables[col][:].reshape(-1)
            for t,v in zip(times,vals,strict=True):
                if not getattr(v,"mask",False) and math.isfinite(v):rows.append((t,i,word(v)))
    meta["buoy-bundle"]=table("buoy-bundle",BUOY_FIELDS,rows,{"url":BUOY,"sha256":sha(p)})
    if len(meta["buoy-bundle"]["series"])<4:raise ValueError("insufficient real station sensors")
    rows=[]
    original=json.loads((HERE/"inputs.json").read_text())
    for i,col in enumerate(SPECS):
        p=HERE/"_fields"/(col+".bin")
        if sha(p)!=original[col]["data_sha"]:raise ValueError("field changed")
        for t,w in struct.iter_unpack("<qQ",p.read_bytes()):rows.append((t,i,w))
    meta["all-five"]=table("all-five",list(SPECS),rows,{"base_manifest":sha(HERE/"inputs.json")})
    known=HERE/"panel-inputs.json"
    if known.exists() and json.loads(known.read_text())!=meta:raise ValueError("panel identity changed")
    known.write_text(json.dumps(meta,indent=2),encoding="utf-8")
    for name,x in meta.items():print(name,x["rows"],x["series"],flush=True)
def build():
    dest=SRC/"tsdbv2/testdata/paneldiag";dest.mkdir(exist_ok=True)
    for p in (HERE/"driver").glob("*.go"):shutil.copyfile(p,dest/p.name)
    p=dest/"data.go"
    s=p.read_text(encoding="utf-8")
    key="func loadData(name string) *dataset {"
    if s.count(key)!=1:raise ValueError("data entry")
    p.write_text(s.replace(key,key+'\n if name=="building-all" || name=="buoy-bundle" || name=="all-five" {return loadPanel(name)}'),encoding="utf-8")
    shutil.copyfile(HERE/"panel.go.in",dest/"panel.go")
    subprocess.run(["go","build","-o",str(HERE/"paneldiag.exe"),"./tsdbv2/testdata/paneldiag"],cwd=SRC,env=env(),check=True)
def cases():
    x={}
    for s in NAMES:
        for b in WIDTHS:
            for r in range(5 if b==512 else 3):x["capacity",s,b,r]=DIRECT
        for r in range(3):x["merge",s,512,r]=ALL
        x["audit",s,512,0]=ALL
        x["pin",s,512,0]=ALL
    return x
def freeze():
    paths=["panels.py","panel.go.in"]
    meta={n:sha(HERE/n) for n in paths}
    meta["engine_protocol_sha"]=sha(HERE/"freeze.json")
    meta["cases"]=[[*k,v] for k,v in cases().items()]
    f=HERE/"panel-freeze.json"
    if f.is_file() and json.loads(f.read_text())!=json.loads(json.dumps(meta)):raise ValueError("panel protocol changed")
    f.write_text(json.dumps(meta,separators=(",",":")),encoding="utf-8")
def replay():
    freeze()
    plan=cases()
    inputs=json.loads((HERE/"panel-inputs.json").read_text())
    exe=HERE/"paneldiag.exe";ev=dict(env(),QV_PANEL_FIELDS=str(HERE/"_panels"))
    for n,v in inputs.items():
        if sha(HERE/"_panels"/(n+".bin"))!=v["data_sha"]:raise ValueError(n)
    raw=HERE/"panel-raw.jsonl"
    build_lock=dict(binary=sha(exe),protocol=sha(HERE/"panel-freeze.json"),inputs=sha(HERE/"panel-inputs.json"))
    lock=HERE/"panel-plan.json"
    if lock.is_file() and json.loads(lock.read_text())!=build_lock:raise ValueError("panel build or data changed")
    lock.write_text(json.dumps(build_lock,indent=2))
    seen=set()
    if raw.exists():
        for l in raw.read_text().splitlines():
            x=json.loads(l);seen.add((x["Mode"],x["Data"],x["Batch"],x["Rep"],x["Arm"]))
    keys=list(plan);random.Random(44071).shuffle(keys)
    keys.sort(key=lambda k:k[2]!=512)
    with raw.open("a",encoding="utf-8",buffering=1) as f:
        for mode,s,b,r in keys:
            arms=list(plan[mode,s,b,r])
            random.Random(sum(map(ord,mode+s))+b).shuffle(arms)
            if r%2:arms.reverse()
            rot=(r//2)%len(arms)
            for arm in arms[rot:]+arms[:rot]:
                key=(mode,s,b,r,arm)
                if key in seen:continue
                with tempfile.TemporaryDirectory(prefix="panel-",dir=HERE/"_db") as db:
                    p=subprocess.run([str(exe),arm,s,mode,str(b),db],env=ev,capture_output=True,text=True,timeout=180)
                    if p.returncode:raise RuntimeError(str(key)+"\n"+p.stderr)
                    x=json.loads(p.stdout)
                    if x["N"]!=inputs[s]["rows"] or x["Checked"]!=x["N"] or x["Layout"]["Rows"]!=x["N"]:raise ValueError(key)
                    x["Rep"]=r;f.write(json.dumps(x,separators=(",",":"))+"\n");seen.add(key)
                    if len(seen)%60==0:print("panel",len(seen),flush=True)
    print("panel complete",len(seen),flush=True)
if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("action",choices=("freeze","run"))
    if ap.parse_args().action=="freeze":freeze()
    else:freeze();prepare();build();replay()
