"""Replay the existing paired-flush receipts offline. All times are nanoseconds."""
from bisect import bisect_left, bisect_right
from collections import Counter
import gzip
from itertools import pairwise
import json
from pathlib import Path

from release_schedule import FULL, merge_numbers, saturated, table_ends, table_memory_floor, work

HERE = Path(__file__).resolve().parent


def archive(name):
    return json.loads(gzip.decompress((HERE / f"{name}-results.json.gz").read_bytes()))["runs"]


def overlap(a, b, start, end):
    return max(0, min(b, end) - max(a, start))


def last_reader_gate(reads, last_batch):
    # The next seven-round epoch waits for both the writer and the previous
    # 125 latest requests. Four-point requests precede the latest in each step.
    epoch = (last_batch - 513) // 448
    return reads["latest"][epoch * 125 - 1][1] if epoch > 0 else 0


def exact_merges(r):
    trace, commits = r["Tail"], r["Commits"]
    ends = table_ends(commits)
    merges = dict(zip(merge_numbers(commits), trace["OnlineMerges"], strict=True))
    reads = [q for family in trace["Reads"].values() for q in family]
    # Commit times count from first head sealed, trace from first flush start.
    # The first flush starts between that seal and its StepSealed hook.
    offset_lo = max(-commits[0]["StartNS"],
                    max(end - commits[i+1]["StartNS"] for i, (_, end) in merges.items()))
    assert offset_lo <= 0
    output = []
    for i, (start, end) in merges.items():
        assert commits[i]["Tables"] == 2
        waits = [(a, b) for a, b in trace["SealWaits"] if overlap(a, b, start, end)]
        api_pins = [q for q in reads if q[3] <= start < q[1]]
        item = {"commit": i+1, "merge_ns": end-start, "pin_candidates": len(api_pins),
                "query_barrier_overlap_ns": sum(overlap(q[2], q[3], start, end) for q in reads),
                "batch_capacity": [0, 0], "seal_overlap_ns": 0}
        n = sum(c["Tables"] for c in commits[:i+1])
        if waits:
            (a, b), = waits
            assert a <= start <= end <= b and commits[i+1]["Tables"] == 1 and commits[i+2]["Tables"] == 2
            # With a pair in flight one table is queued, and n+2 is already
            # published but cannot seal. Credit allows work through n+3.
            lo, hi = ends[n+2]
            last, same = ends[n+3]
            assert last == same and last_reader_gate(trace["Reads"], last) <= start
            # Both of that subsequent pair were sealed before its observed pop.
            # Using offset=0 gives the conservative upper bound for fill time.
            fill = commits[i+2]["StartNS"] - b
            # When a pre-swap foreground reader may still pin both inputs,
            # wait for its API exit before spending the single credit.
            safe_start = max([start, *(q[1] for q in api_pins)])
            shift = overlap(a, b, safe_start, end)
            # Retain the observed wakeup delay after merge end as well as the
            # next table's observed service/admission time in the shifted replay.
            full_lead = end - (b - shift + fill)
            item.update(batch_capacity=[last-hi, last-lo], blocked_through=[lo, hi], last=last,
                        seal_overlap_ns=overlap(a, b, start, end), shift_after_pins_ns=shift,
                        fill_bound_ns=fill, full_table_lead_lower_ns=full_lead)
        else:
            assert n == len(ends)-2 and commits[i+1]["HeadSealedNS"] <= start
        output.append(item)
    # An upper bound on removable idle time on the serial flush worker. Include
    # every transition after the first actionable commit. Where an end is
    # missing, even its busy time after the manifest is credited as "idle".
    gaps, merge_gaps = [], []
    for i in range(next(iter(merges)), len(commits)-1):
        if i in merges:
            duration = commits[i+1]["StartNS"] - merges[i][1]  # upper offset is zero
            merge_gaps.append(duration)
        else:
            duration = commits[i+1]["StartNS"] - commits[i]["PublishedNS"]
        assert duration >= 0
        gaps.append(duration)
    assert max(q[1] for q in reads) < commits[-1]["PublishedNS"] + offset_lo
    return dict(windows=output, seal_total_ns=r["SealWaitNS"], write_ns=r["WriteNS"],
                all_gap_cap_ns=sum(gaps), merge_gap_cap_ns=sum(merge_gaps),
                nonfinal_merge_gap_cap_ns=sum(merge_gaps[:-1]))


def publications(r):
    t = r["Tail"]
    ids, times = zip(*t["Published"])
    assert ids[-1] == 4096 and all(0 < b-a <= 4 for a, b in pairwise((0, *ids)))
    assert all(a <= b for a, b in pairwise(times))
    waits = {ids[bisect_right(times, a)-1]: (a, b) for a, b in t["SealWaits"]}
    assert len(waits) == len(t["SealWaits"])
    ends = [0]
    for seq in ids:
        if seq-ends[-1] >= FULL or seq == ids[-1]:
            ends.append(seq)
    assert all(lo <= p <= hi for p, (lo, hi) in zip(ends, table_ends(r["Commits"]), strict=True))
    # Align within THIS run. At every recorded commit head, the seal timestamp
    # follows that table's last publication and any seal wait, and precedes the
    # first publication of the following table on the single ingest worker.
    lower, upper = [], []
    head = 1
    for c in r["Commits"]:
        seq = ends[head]
        j = bisect_left(ids, seq)
        lower.append(max(times[j], waits.get(seq, (0, 0))[1]) - c["HeadSealedNS"])
        if j+1 < len(ids):
            upper.append(times[j+1] - c["HeadSealedNS"])
        last = head + c["Tables"] - 1
        assert ends[last] - ends[head-1] == c["Rows"] // 512
        head = last + 1
    assert max(lower) <= min(upper)
    return ends, waits, ids, times, max(lower), min(upper)


def batch_windows(r):
    ends, waits, ids, times, lo, hi = publications(r)
    c, t = r["Commits"], r["Tail"]
    reads = [q for family in t["Reads"].values() for q in family]
    windows = []
    for i in merge_numbers(c):
        # This trace lacks the WAL-truncated hook. Manifest <= actual release
        # <= next commit start. The clock bounds widen that bracket outwards.
        release_lo = c[i]["PublishedNS"]+lo
        release_hi = c[i+1]["StartNS"]+hi
        n = sum(v["Tables"] for v in c[:i+1])
        pin_candidates = sum(q[5] <= release_hi and q[1] >= release_lo for q in reads)
        barrier_candidates = sum(overlap(q[3], q[5], release_lo, release_hi) > 0 for q in reads)
        if n+3 >= len(ends):
            assert ends[-1] == ids[-1] and times[-1] < release_lo
            windows.append(dict(commit=i+1, batches=0, pin_candidates=pin_candidates,
                                barrier_candidates=barrier_candidates))
            continue
        blocked, last = ends[n+2:n+4]
        a, b = waits[blocked]
        earliest = max(a, release_lo)
        assert c[i]["Tables"] == 2 and earliest < b and last_reader_gate(t["Reads"], last) <= earliest
        shift = b - earliest
        seen = []
        for family, rows in t["Reads"].items():
            for j, (_, _, target, _, capture, wake) in enumerate(rows, 1):
                if not (blocked < target <= last and capture < b and wake > earliest):
                    continue
                pub = times[bisect_left(ids, target)]
                seen.append(dict(family=family, request=j, target=target, pending_batches=target-blocked,
                                 admitted_by_earliest=capture <= earliest,
                                 target_wait_cap_ns=max(0, pub-max(earliest, capture)),
                                 equal_service_cap_ns=min(shift, pub-capture)))
        windows.append(dict(commit=i+1, blocked=blocked, last=last, batches=last-blocked,
                            shift_cap_ns=shift, fill_ns=times[bisect_left(ids, last)]-b,
                            pin_candidates=pin_candidates, barrier_candidates=barrier_candidates, requests=seen))
    return {"offset_ns": [lo, hi], "windows": windows, "ends": ends}


def main():
    exact = next(r for r in archive("tail") if r["version"] == "paired")
    visibility = archive("visibility")
    observations = [r for r in archive("study") if r["version"] == "paired"] + [exact] + visibility
    phases = Counter()
    for r in observations:
        widths = [c["Tables"] for c in r["Commits"]]
        first_pair = widths.index(2)+1
        assert saturated(first_pair, False) == widths
        phases[first_pair] += 1
    bounds = table_ends(exact["Commits"])
    result = {"exact": exact_merges(exact), "first_pair_counts": dict(phases),
              "table_memory_bytes": table_memory_floor(), "visibility": {}, "saturated": {}}
    for phase in sorted(phases):
        result["saturated"][phase] = {label: work(saturated(phase, release), bounds)
                                      for label, release in (("before", False), ("credit", True))}
    for r in visibility:
        if r["mode"] == "trace":
            v = batch_windows(r)
            ends = [(e, e) for e in v.pop("ends")]
            widths = [c["Tables"] for c in r["Commits"]]
            v["before"] = work(widths, ends)
            assert v["before"]["old_rows"] == [r["old_rows"]] * 2
            v["credit"] = work(saturated(widths.index(2)+1, True), ends)
            result["visibility"][r["version"]] = v
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
