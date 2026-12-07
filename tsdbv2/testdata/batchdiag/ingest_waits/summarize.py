"""Recompute timing and interval intersections from the archived trace without running V2."""
import argparse
import gzip
import json
from bisect import bisect_left
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent


def ordered(events, lo, hi):
    last = lo
    for e in events:
        if not last <= e["Start"] <= e["End"] <= hi:
            raise ValueError(f"unordered or out-of-window {e}")
        last = e["End"]


def totals(events):
    out = Counter()
    for e in events:
        out[e["Stage"]] += e["End"] - e["Start"]
    return dict(out)


def intersection(windows, events):
    """Total time by stage where two internally disjoint time series overlap."""
    i = 0
    out = Counter()
    for lo, hi in windows:
        while i < len(events) and events[i]["End"] <= lo:
            i += 1
        j = i
        while j < len(events) and events[j]["Start"] < hi:
            e = events[j]
            out[e["Stage"]] += max(0, min(hi, e["End"]) - max(lo, e["Start"]))
            j += 1
    return dict(out)


def by_memtable(start, admitted, full, worker):
    ends = [e["End"] for e in worker if e["Stage"] == "auto seal" and e["End"] < admitted]
    periods = []
    for end in [*ends, admitted]:
        windows = [(max(start, a), min(end, b)) for a, b in full if a < end and start < b]
        periods.append(dict(before_room_ns=sum(b - a for a, b in windows),
                            by_worker_ns=intersection(windows, worker)))
        start = end
    return periods


def summarize(evidence):
    r, f = evidence["trace"], evidence["forecast"]
    o = r["Observation"]
    start, admitted, flushed, synced = (r[k] for k in ("Start", "Admitted", "Flushed", "Synced"))
    published, sealed = o["Published"], o["FinalSealed"]
    if not start < admitted <= published <= sealed <= flushed <= synced:
        raise ValueError("incorrect measurement landmarks")
    if (r["Tags"], r["Rows"], r["Checked"]) != (f["panel"]["tags"], f["panel"]["rows"], f["panel"]["rows"]):
        raise ValueError("field input or bitwise verification differs")
    if (r["MemtableBytes"], r["IngestBlock"], r["MaxParts"], r["Batch"], r["PartitionNS"], r["FlushAgeNS"]) != (
            32 << 20, 2048, 32, 512, 31 * 86400 * 10**9, 120 * 10**9):
        raise ValueError("different automatic seal configuration")
    auto = o["AutoSeals"]
    expected_min, expected_max = f["auto_seals"]
    row_lo, row_hi = f["rows_per_auto_seal"]
    if not expected_min <= len(auto) <= expected_max or r["SealCalls"] != 1 + len(auto):
        raise ValueError("size-trigger prediction or last seal differs")
    if any(not row_lo <= s["Rows"] <= row_hi or s["Bytes"] < r["MemtableBytes"] for s in auto):
        raise ValueError("unexpected natural cut")
    if (r["Stats"]["Merges"] or len(r["Commit"]) != r["SealCalls"] or
            r["Stats"]["Commits"] != r["SealCalls"] or r["Layout"]["Parts"] != f["partitions"]):
        raise ValueError("unexpected commit, merge or partition count")

    blocked = r["SealedQueueWait"] or []
    for events, stop in [(o["Admission"], admitted), (o["Worker"], published), (o["WAL"], published),
                         (r["Commit"], flushed), (blocked, flushed)]:
        ordered(events, start, stop)
    releases = o["QueueReleased"]
    if releases != sorted(releases) or not start <= releases[0] <= releases[-1] <= published:
        raise ValueError("invalid ingest queue releases")

    # A single producer cannot refill the queue while it is asleep. Its first
    # subsequent queue take is precisely when the full condition became false.
    full = []
    for e in o["Admission"]:
        i = bisect_left(releases, e["Start"])
        if i == len(releases) or releases[i] > e["End"]:
            raise ValueError(f"no handoff freed this waiting producer: {e}")
        full.append((e["Start"], releases[i]))
    wait_ns = sum(totals(o["Admission"]).values())
    full_ns = sum(end - begin for begin, end in full)
    covered = intersection(full, o["Worker"])
    if sum(covered.values()) > full_ns or full_ns > wait_ns or wait_ns > admitted - start:
        raise ValueError("wait budget double-counted")
    nested = intersection(full, o["WAL"])
    if sum(nested.values()) > covered.get("wal append", 0):
        raise ValueError("WAL detail exceeds its parent")
    periods = by_memtable(start, admitted, full, o["Worker"])
    if sum(p["before_room_ns"] for p in periods) != full_ns:
        raise ValueError("per-memtable wait budget differs")
    phases = dict(
        feed=admitted-start, drain_ingest=published-admitted, final_seal=sealed-published,
        finish_commits=flushed-sealed, final_sync=synced-flushed, write_flush_sync=synced-start,
    )
    disk = evidence["disk"]
    if disk["final"] != disk["data"] + disk["MANIFEST"] + disk["SERIES"] or disk["files"] != f["partitions"] + 2:
        raise ValueError("incomplete final database")
    return dict(
        engine=evidence["engine"], go=evidence["go"], forecast=f,
        rows=r["Rows"], checked=r["Checked"], ns=phases, stats=r["Stats"],
        natural_seals=auto, final_seal_rows=r["Rows"] - sum(s["Rows"] for s in auto),
        admission=dict(calls=(r["Rows"] + r["Batch"]-1) // r["Batch"], blocked=len(full),
                       wait_ns=wait_ns, before_room_ns=full_ns, after_room_ns=wait_ns-full_ns,
                       before_room_by_worker_ns=covered, before_room_unassigned_ns=full_ns-sum(covered.values()),
                       before_room_by_wal_ns=nested, before_room_sealed_full_ns=sum(intersection(full, blocked).values())),
        worker_ns=totals(o["Worker"]), wal_detail_ns=totals(o["WAL"]), wal_bytes=o["WALBytes"],
        admission_by_memtable=periods,
        wal_writes=sum(e["Stage"] == "file write" for e in o["WAL"]),
        sealed_queue=dict(blocks=len(blocked), wait_ns=sum(totals(blocked).values())),
        commits=dict(count=len(r["Commit"]), during_feed_ns=sum(intersection([(start, admitted)], r["Commit"]).values()),
                     total_ns=sum(totals(r["Commit"]).values())),
        disk=disk,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=Path, default=HERE / "trace.json.gz")
    args = parser.parse_args()
    with gzip.open(args.trace) as src:
        print(json.dumps(summarize(json.load(src)), indent=2))
