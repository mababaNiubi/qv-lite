"""Print aggregate and per-request views of the recorded field traces."""
import argparse
import gzip
import json
import math
from pathlib import Path
from statistics import median

RAW = Path(__file__).with_name("measurements.json.gz")


def percentile(values, q):
    return sorted(values)[math.ceil(q * len(values)) - 1]


def summarize_query(cell):
    rounds = cell["Rounds"]
    first = rounds[0]["Samples"]
    n = len(first)
    replay = cell["Replay"]
    rows = [s["DecodedRows"] for s in first]
    reads = sum(s["Reads"] for s in first)

    def per_request(*fields):
        return median(sum(s[k] for s in r["Samples"] for k in fields) / n / 1000 for r in rounds)

    def subset(missing, *fields):
        totals = []
        for r in rounds:
            samples = [s for s in r["Samples"] if bool(s["Reads"]) == missing]
            if samples:
                totals.append(sum(s[k] for s in samples for k in fields) / len(samples) / 1000)
        return median(totals) if totals else None

    return dict(n=n, returned=rounds[0]["Traced"]["Rows"], decoded=sum(rows), mean_rows=sum(rows)/n,
                rows_p50=percentile(rows,.5), rows_p99=percentile(rows,.99), rows_max=max(rows),
                reads=reads, miss_requests=sum(s["Reads"]>0 for s in first),
                raw_frames=sum(s["RawFrames"] for s in first), expanded=sum(s["Expanded"] for s in first),
                time_us=per_request("TimeNS"), value_us=per_request("ValueNS"),
                target_us=per_request("TimeNS","ValueNS"), zstd_us=per_request("ZstdNS"), copy_us=per_request("CopyNS"),
                crc_us=per_request("CRCNS"), io_us=per_request("ReadNS"),
                miss_zstd_us=subset(True,"ZstdNS"), hit_target_us=subset(False,"TimeNS","ValueNS"),
                mem_frame_us=median(replay["FrameNS"])/n/1000, mem_target_us=median(replay["TargetNS"])/n/1000,
                control_mean_us=median(r["Control"]["TotalNS"] for r in rounds)/n/1000,
                control_p99_us=median(r["Control"]["P99NS"] for r in rounds)/1000,
                control_max_us=max(r["Control"]["MaxNS"] for r in rounds)/1000,
                traced_over_5ms=sum(s["APINS"]>5_000_000 for r in rounds for s in r["Samples"]))


def summarize_write(w, phase):
    events = [e for e in w["Events"] if e["Phase"] == phase]
    keys = ("InputRows","OldRows","PreviouslyMergedRows","FrameBytes","ExtentBytes","InputFrames",
            "DirectoryBytes","ContiguousBytes","IdenticalBytes","DirectoryIdenticalBytes","DirectoryIdenticalFrames")
    total = {k:sum(e[k] for e in events) for k in keys}
    return dict(events=len(events), rows=w["Study"]["Rows"], old_per_million=total["OldRows"]*1e6/w["Study"]["Rows"],
                final_bytes=w["Disk"]["final"], **total)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, nargs="?", default=RAW)
    args = parser.parse_args()
    with gzip.open(args.input) as f:
        evidence = json.load(f)
    for name, panel in evidence["queries"].items():
        for mode, cell in panel["Queries"].items():
            print("query",name,mode,json.dumps(summarize_query(cell)))
        if "Coverage" in panel:
            cover = panel["Coverage"]
            print("window",name,json.dumps({k:sum(w[k] for w in cover) for k in cover[0]}))
    for w in evidence["writes"]:
        for phase in ("online","final"):
            print("write",w["Name"],w["Batch"],w["MaxParts"],w["Seal"],phase,json.dumps(summarize_write(w, phase)))
