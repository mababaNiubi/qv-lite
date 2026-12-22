"""Count each pprof sample once at its appendBatch call site, including inlined frames."""
import argparse
import hashlib
import json
import re
import subprocess
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
DB = "github.com/mababaNiubi/qv-lite/tsdbv2.(*DB)."
APPEND = re.compile(re.escape(DB + "appendBatch") + r" .*?[/\\]write\.go:(\d+):")
LOCATION = re.compile(r"\s*(\d+): (0x[0-9a-f]+)(?: M=(\d+))?")
SAMPLE = re.compile(r"\s*(\d+)\s+(\d+):\s*([\d ]*)")

# The keys refer to write.go at the measured revision. Returning an unknown
# line to the shared bucket keeps it out of both competing attribution groups.
WRITE_SOURCE = "0bd9eced0f4edbea4cafb670e2c37d7ac1ffdb53"
MEMORY = {104: "find buffer", 105: "last timestamp", 107: "last timestamp", 108: "last timestamp",
          109: "last timestamp", 110: "last timestamp", 114: "append row", 115: "touched series",
          116: "touched series", 117: "touched series"}
WAL = {100: "reset", 120: "encode row", 125: "finish frame"}


def count_profile(path):
    raw = subprocess.check_output(["go", "tool", "pprof", "-raw", str(path)], text=True)
    head, table = raw.split("\nLocations\n", 1)
    table, mappings = table.split("\nMappings\n", 1)
    bases = {int(i): int(start, 16) - int(offset, 16) for i, start, offset in
             re.findall(r"^(\d+): (0x[\da-f]+)/0x[\da-f]+/(0x[\da-f]+)", mappings, re.M)}
    meta, samples = head.split("samples/count cpu/nanoseconds\n", 1)
    period = int(re.search(r"^Period: (\d+)$", meta, re.M)[1])
    locations, addresses = {}, {}
    for line in table.splitlines():
        match = LOCATION.match(line)
        if match:
            loc = int(match[1])
            locations[loc] = []
            if match[3]:
                addresses[loc] = hex(int(match[2], 16) - bases[int(match[3])])
        locations[loc].append(line)

    process, by_line, compare_pcs = Counter(), Counter(), Counter()
    for line in samples.splitlines():
        if not line.strip():
            continue
        n, ns, ids = SAMPLE.fullmatch(line.rstrip()).groups()
        n = int(n)
        if int(ns) != n * period:
            raise ValueError("unexpected CPU sample weight")
        ids = [int(loc) for loc in ids.split()]
        stack = "\n".join(frame for loc in ids for frame in locations[loc])
        sites = APPEND.findall(stack)
        if sites:
            if len(sites) != 1 or DB + "ingestBlock " not in stack:
                raise ValueError("unexpected appendBatch call chain")
            by_line[int(sites[0])] += n
            if sites[0] == "107" and APPEND.search(locations[ids[0]][0]):
                compare_pcs[addresses[ids[0]]] += n
            stage = "appendBatch"
        elif DB + "ingestLoop " in stack:
            stage = "other ingest worker"
        elif DB + "flushLoop " in stack:
            stage = "flush worker"
        elif DB + "WriteBatch " in stack:
            stage = "write caller"
        else:
            stage = "other process"
        process[stage] += n
    return period, process, by_line, compare_pcs


def breakdown(lines):
    groups, details = Counter(), Counter()
    for line, count in lines.items():
        group = "shared"
        if line in MEMORY:
            group = "memtable"
        elif line in WAL:
            group = "WAL frame"
        groups[group] += count
        details[MEMORY.get(line) or WAL.get(line) or "shared"] += count
    return dict(groups=groups, details=details, source_lines=dict(sorted(lines.items())))


def summarize(directory):
    capture = json.loads((directory / "capture.json").read_bytes())
    # Documentation-only commits can reuse this map. Refuse a different
    # write.go even if it happens to compile under a later engine revision.
    def blob(revision):
        return subprocess.check_output(["git", "rev-parse", revision + ":tsdbv2/write.go"], cwd=HERE).strip()

    if blob(capture["engine"]) != blob(WRITE_SOURCE) or capture["write_blob"] != blob(WRITE_SOURCE).decode():
        raise ValueError("source line grouping must be reviewed for the new write.go")
    all_sites, all_stages, all_compare_pcs = Counter(), Counter(), Counter()
    rows = []
    for w in capture["windows"]:
        path = directory / w["profile"]
        if hashlib.sha256(path.read_bytes()).hexdigest() != w["sha256"]:
            raise ValueError(f"profile fingerprint changed: {path}")
        period, stages, sites, pcs = count_profile(path)
        if period != 10_000_000 or sum(sites.values()) != stages["appendBatch"]:
            raise ValueError("unrecognized sample period or missing call sites")
        rows.append(dict(profile=w["profile"], sample_period_ns=period, process=stages,
                         compare_pcs=pcs, **breakdown(sites)))
        all_sites.update(sites)
        all_stages.update(stages)
        all_compare_pcs.update(pcs)
    instructions = {pc: dict(samples=n, instruction=capture["compare_instructions"][pc])
                    for pc, n in all_compare_pcs.most_common()}
    return dict(windows=rows, process=all_stages, compare_pcs=instructions, **breakdown(all_sites))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, default=HERE)
    args = parser.parse_args()
    print(json.dumps(summarize(args.dir), indent=2))
