"""Attribute the caller's flush wait by intersecting it with serialized commit intervals."""
import argparse
import gzip
import json
from collections import Counter
from pathlib import Path

EDGES = ("begin", "catalog_ready", "rows_encoded", "images_ready", "archives_ready",
         "manifest_ready", "published", "wal_retired")
PHASES = ("enter_commit", "catalog", "encode_rows", "finish_images", "append_archives",
          "publish_manifest", "swap_snapshot", "retire_wal", "finish_commit")
PARENT = {"archive_write": "append_archives", "archive_sync": "append_archives",
          "manifest_sync": "publish_manifest"}


def summarize(window):
    t = window["Trace"]
    start, admitted, published, sealed, flushed, synced = (
        t[k] for k in ("Start", "Admitted", "Published", "Sealed", "Flushed", "Synced"))
    if not start < admitted <= published <= sealed <= flushed <= synced:
        raise ValueError("invalid caller landmarks")
    tables, edges, calls = t["Tables"], t["Edges"], t["FileCalls"]
    stats = window["Stats"]
    if (stats["Merges"] or stats["Commits"] != len(tables) or len(edges) != len(tables)*len(EDGES)
            or sum(m["Rows"] for m in tables) != window["Rows"] or window["Rows"] != window["Checked"]):
        raise ValueError("incomplete flush or read-back")
    expected_calls = {"archive_write": stats["PartsWritten"], "archive_sync": stats["PartsWritten"],
                      "manifest_sync": stats["Commits"]}
    if Counter(c["Stage"] for c in calls) != expected_calls:
        raise ValueError("missing or unexpected file calls")

    def overlap(lo, hi):
        return max(0, min(flushed, hi) - max(sealed, lo))

    phases = dict.fromkeys(PHASES, 0)
    file_ns = dict.fromkeys(PARENT, 0)
    touched = []
    previous_end, cursor = start, 0
    for i, m in enumerate(tables):
        markers = edges[i*len(EDGES):(i+1)*len(EDGES)]
        times = [m["Start"], *(e["At"] for e in markers), m["End"]]
        if ([e["Stage"] for e in markers] != list(EDGES) or times != sorted(times)
                or not start <= m["SealedAt"] <= times[0] or not previous_end <= times[0] <= times[-1] <= flushed):
            raise ValueError(f"invalid commit timeline for table {i+1}")
        previous_end = times[-1]
        ns = overlap(times[0], times[-1])
        if ns:
            touched.append(dict(table=i+1, rows=m["Rows"], overlap_ns=ns))
        for name, lo, hi in zip(PHASES, times[:-1], times[1:], strict=True):
            phases[name] += overlap(lo, hi)
            # Flush owns these calls. Each must occur wholly in its parent
            # operation and is a detail of that interval, never additive.
            while cursor < len(calls) and calls[cursor]["Start"] < hi:
                c = calls[cursor]
                if (PARENT[c["Stage"]] != name or not lo <= c["Start"] <= c["End"] <= hi
                        or (cursor and calls[cursor-1]["End"] > c["Start"])):
                    raise ValueError(f"unexpected file call {c}")
                file_ns[c["Stage"]] += overlap(c["Start"], c["End"])
                cursor += 1
    wait = flushed - sealed
    phases["outside_commits"] = wait - sum(phases.values())
    if (cursor != len(calls) or phases["outside_commits"] < 0
            or wait != phases["outside_commits"] + sum(m["overlap_ns"] for m in touched)
            or file_ns["archive_write"] + file_ns["archive_sync"] > phases["append_archives"]
            or file_ns["manifest_sync"] > phases["publish_manifest"]):
        raise ValueError("commit intervals do not reconcile with caller time")
    return dict(feed_ns=admitted-start, tail_ns=synced-admitted, tail_process_cpu_ns=t["TailCPUNS"],
                drain_ingest_ns=published-admitted, seal_ns=sealed-published,
                wait_commits_ns=wait, final_sync_ns=synced-flushed, overlapping_tables=touched,
                commit_phases_ns=phases, nested_file_ns=file_ns, disk=window["Disk"],
                final_sha256=window["FinalSHA256"], checked=window["Checked"])


def report(study):
    windows = [summarize(w) for w in study["windows"]]
    budget = study["budget"]
    captures = [i for i, w in enumerate(windows) if w["tail_ns"] >= budget["threshold_ns"]]
    if (captures and captures != [len(windows)-1]) or len(windows) > budget["max_windows"]:
        raise ValueError("capture ran past its stopping condition")
    outcome = "in_progress"
    if captures:
        outcome = "captured"
    elif len(windows) == budget["max_windows"]:
        outcome = "budget_exhausted"
    return dict(engine=study["engine"], budget=budget, outcome=outcome, windows=windows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path, nargs="?", default=Path(__file__).with_name("trace.json.gz"))
    with gzip.open(parser.parse_args().trace, "rt", encoding="utf-8") as src:
        print(json.dumps(report(json.load(src)), indent=2))
