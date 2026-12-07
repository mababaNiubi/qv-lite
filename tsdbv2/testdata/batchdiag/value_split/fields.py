"""Create bit-exact, time-preserving input files from declared public fields."""
import csv
import datetime as dt
import hashlib
from itertools import islice
import json
import math
import os
from pathlib import Path
import struct
import sys
import urllib.request
import zipfile
from build import HERE

CACHE=Path(os.environ.get("QV_FIELD_DATA_DIR",Path.home()/"AppData/Local/Temp/qv-lite-public-column-data"))
SPECS={
    "room6":("energydata_complete.csv","RH_6",0,19735),
    "voltage":("household_power_consumption.txt","Voltage",450000,131072),
    "oil":("ETTm2.csv","OT",8192,65536),
    "air":("41009h2024.nc","air_temperature",0,None),
    "ec2":("ec2_cpu_utilization_24ae8d.csv","value",0,None),
}
URLS={
    "energydata_complete.csv":"https://archive.ics.uci.edu/static/public/374/appliances+energy+prediction.zip",
    "household_power_consumption.txt":"https://archive.ics.uci.edu/static/public/235/individual+household+electric+power+consumption.zip",
    "ETTm2.csv":"https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETT-small/ETTm2.csv",
    "41009h2024.nc":"https://dods.ndbc.noaa.gov/thredds/fileServer/data/stdmet/41009/41009h2024.nc",
    "ec2_cpu_utilization_24ae8d.csv":"https://raw.githubusercontent.com/numenta/NAB/master/data/realAWSCloudwatch/ec2_cpu_utilization_24ae8d.csv",
}
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def source(name):
    raw=HERE/"_sources"/name
    for p in (raw,CACHE/name,HERE.parent/"frame-fallback-v5/_sources"/name):
        if p.is_file():return p
    raw.parent.mkdir(exist_ok=True)
    url=URLS[name]
    with urllib.request.urlopen(url,timeout=45) as f:body=f.read()
    if url.endswith(".zip"):
        import io
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            key,=[k for k in z.namelist() if Path(k).name==name]
            body=z.read(key)
    raw.write_bytes(body)
    return raw
def values(p,col,start,count):
    if p.suffix==".nc":
        sys.path.insert(0,str(CACHE/"python-netcdf"))
        import netCDF4
        with netCDF4.Dataset(p) as f:
            t=f.variables["time"]
            vals=f.variables[col]
            if str(vals.dtype)!="float32":raise ValueError("expected native Float32 field")
            dates=netCDF4.num2date(t[:],t.units,calendar=getattr(t,"calendar","standard"))
            for ts,v in zip(dates,vals[:].reshape(-1),strict=True):
                if not getattr(v,"mask",False) and math.isfinite(v):
                    yield ts.strftime("%Y-%m-%d %H:%M:%S"),float(v)
        return
    meter=p.suffix==".txt"
    with p.open(encoding="utf-8-sig",newline="") as f:
        for row in islice(csv.DictReader(f,delimiter=";" if meter else ","),start,None if count is None else start+count):
            v=row[col].strip()
            if v in ("","?","NA","NaN"):continue
            if meter:
                d,m,y=row["Date"].split("/")
                ts=f"{y}-{int(m):02d}-{int(d):02d} "+row["Time"]
            else:ts=next(iter(row.values())).strip()
            yield ts,float(v)
def prepare():
    path=HERE/"_fields";path.mkdir(exist_ok=True)
    manifest={}
    import calendar
    for name,(filename,col,start,count) in SPECS.items():
        p=source(filename)
        dest=path/(name+".bin")
        rows=0;previous=-1;begin=last=None
        with dest.open("wb") as f:
            for ts,v in values(p,col,start,count):
                stamp=calendar.timegm(dt.datetime.fromisoformat(ts).timetuple())*10**9
                if stamp<=previous:raise ValueError("timestamps")
                begin=begin or ts;last=ts;previous=stamp
                f.write(struct.pack("<qd",stamp,v));rows+=1
        if rows<512:raise ValueError("empty field")
        manifest[name]=dict(column=col,url=URLS[filename],first=begin,last=last,rows=rows,start=start,
                            limit=count,source_sha=sha(p),data_sha=sha(dest))
        print(name,rows,begin,last,flush=True)
    known=HERE/"inputs.json"
    if known.exists() and json.loads(known.read_text())!=manifest:raise ValueError("input identity changed")
    known.write_text(json.dumps(manifest,indent=2),encoding="utf-8")
if __name__=="__main__":prepare()
