"""Predict V2 compactions from the per-partition flush sizes of a field replay.

The input panels have unique keys and no expiration, so input and output row
counts agree. File-generation predictions assume no reader pins or rollover.
"""
import argparse
import gzip
import hashlib
import json
import struct
from collections import defaultdict
from dataclasses import dataclass, replace
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
ARCHIVES = REPO / "bin/audit/v2spike/clock-steps-v5"
QUARTER = "bdg-2016-q1"
SUBDIR = {QUARTER: "sustained", "room-jitter": "jitter", "parking": "", "daily-gaps": "", "buoy": ""}
PARTITION = 31 * 86400 * 1_000_000_000


@dataclass(frozen=True)
class Extent:
    rows: int
    lo: int
    hi: int
    merged: bool = False
    generation: int = 0


def flushes(path, digest, seal, register_first=False):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f"field input changed: {path}")
    magic, tags, rows = struct.unpack_from("<4sIQ", data)
    offset = 16
    for _ in range(tags):
        offset += 2 + struct.unpack_from("<H", data, offset)[0]
    if magic != b"PAN1" or len(data) != offset + 20 * rows:
        raise ValueError("invalid PAN1")
    body = memoryview(data)[offset:]
    # The four-writer replay registers each tag with its first real observation
    # before submitted batches. Ordering within a seal doesn't affect its counts.
    first = {}
    if register_first:
        for i, (sid,) in enumerate(struct.iter_unpack("<8xI8x", body)):
            first.setdefault(sid, i)
            if len(first) == tags:
                break
    first_rows = set(first.values())

    def timestamps():
        for i in first.values():
            yield struct.unpack_from("<q", body, i * 20)[0]
        for i, (ts,) in enumerate(struct.iter_unpack("<q12x", body)):
            if i not in first_rows:
                yield ts

    by_pid = {}
    seals = []
    for count, ts in enumerate(timestamps(), 1):
        pid = ts // PARTITION
        span = by_pid.get(pid)
        if span is None:
            by_pid[pid] = [1, ts, ts]
        else:
            span[0] += 1
            span[1] = min(span[1], ts)
            span[2] = max(span[2], ts)
        if count % seal == 0 or count == rows:
            seals.append({p: Extent(*s) for p, s in by_pid.items()})
            by_pid = {}
    return seals


def selected_count(parts, limit, policy):
    if policy == "stock" or limit < 2 or len(parts) != limit + 1:
        return len(parts)
    # Newest first. Merge at least two to restore the part-count bound. An
    # additional older input may at most double the selected encoding work.
    count = 2
    rows = parts[0].rows + parts[1].rows
    while count < len(parts) and parts[count].rows <= rows:
        rows += parts[count].rows
        count += 1
    return count


def predict(seals, limit, policy):
    active = defaultdict(list)
    generations = defaultdict(int)
    written_by_file = defaultdict(int)
    events = []

    # Each merged output starts a fresh archive file. This part of the model
    # requires that the 64 MiB rollover is not reached and readers have drained.
    def append_to_file(pid, extent):
        gen = generations[pid]
        written_by_file[pid, gen] += extent.rows
        return replace(extent, generation=gen)

    for seal, pieces in enumerate(seals, 1):
        for pid, piece in sorted(pieces.items()):
            new = append_to_file(pid, piece)
            parts = active[pid]
            parts.insert(0, new)
            if len(parts) <= limit:
                continue
            count = selected_count(parts, limit, policy)
            selected = parts[:count]
            rows = sum(p.rows for p in selected)
            events.append(dict(
                seal=seal, pid=pid, parts=count, rows=rows, old=rows - new.rows,
                previous=sum(p.rows for p in selected if p.merged),
            ))
            generations[pid] += 1
            merged = Extent(rows, min(p.lo for p in selected), max(p.hi for p in selected), True)
            parts[:count] = [append_to_file(pid, merged)]
    files = {(pid, p.generation) for pid, parts in active.items() for p in parts}
    live_rows = sum(p.rows for parts in active.values() for p in parts)
    retained_rows = sum(written_by_file[key] for key in files) - live_rows
    return dict(
        merges=len(events), input_rows=sum(e["rows"] for e in events),
        old_rows=sum(e["old"] for e in events), events=events,
        files=len(files), retired_rows_in_live_files=retained_rows,
        live={pid: [(p.rows, p.lo, p.hi) for p in parts] for pid, parts in sorted(active.items())},
    )


def verify_stock(predicted, recorded):
    # Map-iteration order across independent partitions is irrelevant. Within
    # each partition compare every merge, including previously compacted rows.
    expected = defaultdict(list)
    actual = defaultdict(list)
    for e in predicted["events"]:
        expected[e["pid"]].append((e["parts"], e["rows"], e["old"], e["previous"]))
    for e in recorded["Events"]:
        if e["Phase"] == "online":
            actual[e["PID"]].append((e["Parts"], e["InputRows"], e["OldRows"], e["PreviouslyMergedRows"]))
    final = {e["PID"]: (e["Parts"], e["OutputRows"]) for e in recorded["Events"] if e["Phase"] == "final"}
    state = {pid: (len(parts), sum(rows for rows, _, _ in parts)) for pid, parts in predicted["live"].items()}
    if actual != expected or state != final:
        raise ValueError(f"model disagrees: {recorded['Name']} {recorded['Batch']}")


def results(archives):
    with gzip.open(HERE.parent / "frame_cost/measurements.json.gz") as f:
        previous = json.load(f)
    seen, summary = {}, []
    for w in previous["writes"]:
        name, limit, seal = w["Name"], w["MaxParts"], w["Seal"]
        register_first = w["Batch"] == "4x512"
        key = (name, seal, register_first)
        if key not in seen:
            panel = archives / SUBDIR[name] / "panels" / (name + ".bin")
            seen[key] = flushes(panel, previous["inputs"][name], seal, register_first)
        seals = seen[key]
        stock = predict(seals, limit, "stock")
        verify_stock(stock, w)
        if w["Batch"] not in ("512", "4x512"):
            continue
        candidate = predict(seals, limit, "bounded")
        summary.append(dict(
            name=name, batch=w["Batch"], seal=seal, limit=limit, source=previous["inputs"][name],
            rows=w["Study"]["Rows"], stock=stock, candidate=candidate,
        ))
    return dict(verified_archived_jobs=len(previous["writes"]), cases=summary)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archives", type=Path, default=ARCHIVES)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    plan = results(args.archives)
    for c in plan["cases"]:
        def brief(p):
            return (p["merges"], p["input_rows"], p["old_rows"], [len(v) for v in p["live"].values()])
        print(c["name"], c["batch"], c["limit"], c["seal"], brief(c["stock"]), brief(c["candidate"]))
    if args.output:
        args.output.write_text(json.dumps(plan, separators=(",", ":")) + "\n", encoding="utf-8")
