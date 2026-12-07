"""Build three observed clock regimes and one untouched occupancy-event holdout."""
import argparse
import csv
import json
import struct
import sys
import tempfile
import zipfile
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROFILE = Path(__file__).resolve().parent.parent / "archive_profile"
sys.path.insert(0, str(PROFILE))
from field_inputs import Panel, ROW
from run import REPO, sha

PARK_URL = "https://opendatasoft-s3.s3.amazonaws.com/downloads/archive/7pgd-bdf2.zip"
DAY = 86400 * 10**9


def source_panel(path):
    raw = path.read_bytes()
    magic, n, rows = struct.unpack_from("<4sIQ", raw)
    pos = 16
    names = []
    for _ in range(n):
        length, = struct.unpack_from("<H", raw, pos)
        pos += 2
        names.append(raw[pos:pos+length].decode())
        pos += length
    if magic != b"PAN1" or len(raw)-pos != ROW.size*rows:
        raise ValueError(path)
    return names, memoryview(raw)[pos:]


def calendar_panel(kind, path, target):
    names, body = source_panel(path)
    first = 1451606400 * 10**9  # 2016-01-01 00:00, source clock
    low = first + 10*DAY if kind == "hourly-mixed" else first
    high = low + 7*DAY
    stamps = [[] for _ in names]
    for ts, sid, _ in ROW.iter_unpack(body):
        if kind == "daily-gaps" or low <= ts < high:
            stamps[sid].append(ts)
    if kind == "hourly-strict":
        keep = {i for i,s in enumerate(stamps) if len(s)==168 and
                all(b-a == DAY//24 for a,b in zip(s,s[1:]))}
    elif kind == "hourly-mixed":
        keep = {i for i,s in enumerate(stamps) if s}
    else:
        # Complete or incomplete end days alone do not qualify as a missing interior day.
        keep = {i for i,s in enumerate(stamps) if 82 <= len(s) <= 90 and
                any(b-a > DAY for a,b in zip(s,s[1:]))}
    with tempfile.TemporaryFile() as out:
        panel = Panel(out)
        for ts, sid, value in ROW.iter_unpack(body):
            if sid in keep and (kind == "daily-gaps" or low <= ts < high):
                panel.add(names[sid], ts, value)
        return panel.save(target)


def parking(source, target):
    tz = timezone(timedelta(hours=11))  # February in Melbourne
    def stamp(s):
        return int(datetime.strptime(s, "%m/%d/%Y %I:%M:%S %p").replace(tzinfo=tz).timestamp()) * 10**9
    dates = (b"02/04/2019", b"02/05/2019", b"02/06/2019", b"02/07/2019")
    start = stamp("02/05/2019 12:00:00 AM")
    states = defaultdict(dict)
    counts = Counter()
    with zipfile.ZipFile(source) as z:
        name, = [n for n in z.namelist() if "/" not in n and n.lower().endswith(".csv")]
        with z.open(name) as f:
            fields = next(csv.reader([f.readline().decode("utf-8-sig")]))
            for line in f:
                # ArrivalTime is the second CSV field and contains no quoted commas.
                first = line.find(b",")+1
                if line[first:first+10] not in dates:
                    continue
                row = dict(zip(fields,next(csv.reader([line.decode("utf-8-sig")])), strict=True))
                if not row["BayId"] or not row["DepartureTime"] or row["VehiclePresent"] not in ("true","false"):
                    counts["missing"] += 1
                    continue
                ts = stamp(row["ArrivalTime"])
                if stamp(row["DepartureTime"]) <= ts:
                    counts["nonpositive_interval"] += 1
                    continue
                by_time = states[row["BayId"]]
                v = int(row["VehiclePresent"]=="true")
                if ts in by_time and by_time[ts] != v:
                    by_time[ts] = None
                    counts["conflicting_row"] += 1
                else:
                    by_time[ts] = v
    events = []
    for bay, observations in states.items():
        previous = None
        for ts,v in sorted(observations.items()):
            if v is not None and previous is not None and previous != v and ts >= start:
                events.append((ts,bay,v))
            previous = v
    with tempfile.TemporaryFile() as out:
        panel = Panel(out)
        for ts,bay,v in sorted(events):
            panel.add(bay,ts,v)
        return {**panel.save(target),"excluded":dict(counts)}


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("cache",type=Path)
    ap.add_argument("names",nargs="+",choices=["hourly-strict","hourly-mixed","daily-gaps","buoy","parking"])
    args=ap.parse_args()
    cache=args.cache.resolve()
    dest=cache/"panels"
    dest.mkdir(parents=True,exist_ok=True)
    old=REPO/"bin/audit/v2spike/_field-series-20261207/panels"
    sources={"hourly-strict":old/"bdg-2016-01.bin","hourly-mixed":old/"bdg-2016-01.bin","daily-gaps":old/"ghcn-2024-q1.bin",
             "buoy":REPO/"bin/audit/v2spike/value-split-layout/_panels/buoy-bundle.bin",
             "parking":cache/"sources/melbourne-2019.zip"}
    for name in args.names:
        source=sources[name]
        index=dest/(name+".json")
        target=dest/(name+".bin")
        if index.exists():
            assert sha(target)==json.loads(index.read_bytes())["panel_sha256"]
            continue
        with tempfile.TemporaryDirectory(dir=dest) as temp:
            output=Path(temp)/target.name
            if name=="parking":
                data=parking(source, output)
            elif name=="buoy":
                import shutil
                shutil.copyfile(source,output)
                names,body=source_panel(output)
                data={"rows":len(body)//ROW.size,"tags":len(names),"panel_sha256":sha(output)}
            else:
                data=calendar_panel(name,source,output)
            data["source_sha256"]=sha(source)
            output.replace(target)
            tmp=Path(temp)/index.name
            tmp.write_text(json.dumps(data,indent=2)+"\n",encoding="utf-8")
            tmp.replace(index)
            print(name,data,flush=True)


if __name__=="__main__":
    main()
