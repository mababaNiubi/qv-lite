"""Use the frozen matrix on a second timed source with observed clock jitter."""
import argparse
import calendar
import csv
import io
import json
import sys
import tempfile
import zipfile
from collections import Counter
from datetime import datetime
from pathlib import Path

import run_study
from panels import Panel, sha

def prepare(cache, source):
    dest=cache/"panels"
    dest.mkdir(parents=True,exist_ok=True)
    index=dest/"room-jitter.json"
    panel_path=dest/"room-jitter.bin"
    if index.exists():
        data=json.loads(index.read_bytes())
        if sha(source)!=data["source_sha256"] or sha(panel_path)!=data["panel_sha256"]:
            raise ValueError("jitter source or panel changed")
        return
    with tempfile.TemporaryDirectory(dir=dest) as stage, tempfile.TemporaryFile() as body:
        panel=Panel(body)
        intervals=Counter()
        last=None
        with zipfile.ZipFile(source) as z, z.open("Occupancy_Estimation.csv") as binary:
            rows=csv.DictReader(io.TextIOWrapper(binary,encoding="utf-8-sig"))
            channels=[k for k in rows.fieldnames if k.startswith("S") and k!="S5_CO2_Slope"]
            for r in rows:
                dt=datetime.strptime(r["Date"]+" "+r["Time"],"%Y/%m/%d %H:%M:%S")
                ts=calendar.timegm(dt.timetuple())
                if last is not None:
                    if ts<=last:raise ValueError("unordered wireless observation")
                    intervals[ts-last]+=1
                for name in channels:
                    panel.add(name,ts*10**9,float(r[name]))
                last=ts
        output=Path(stage)/panel_path.name
        data=panel.save(output)
        data.update(source_sha256=sha(source),interval_seconds=intervals,selector_sha256=sha(Path(__file__)))
        output.replace(panel_path)
        receipt=Path(stage)/index.name
        run_study.write_json(receipt,data)
        receipt.replace(index)


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cache",type=Path,required=True)
    ap.add_argument("--source",type=Path,required=True)
    ap.add_argument("--output",type=Path,required=True)
    args=ap.parse_args()
    prepare(args.cache.resolve(),args.source)
    # Use the same paired runner and binary hooks; keep the original five
    # input receipts and their predeclared job order independently verifiable.
    run_study.NAMES=("room-jitter",)
    sys.argv=[sys.argv[0],"--cache",str(args.cache),"--output",str(args.output)]
    run_study.main()


if __name__=="__main__":
    main()
