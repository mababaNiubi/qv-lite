"""Assess pairing on recorded V2 queue schedules without running the engine."""
from collections import namedtuple
import gzip
import json
from pathlib import Path
from statistics import median


HERE = Path(__file__).resolve().parent
DIAG = HERE.parent


def ready_neighbors(tables):
    ready = []
    for i, (current, following) in enumerate(zip(tables, tables[1:])):
        # The pop is after the previous commit ends and before after_pop. Also,
        # if seal i+2 blocks, the FIFO must still contain both i and i+1.
        known_ready = (i > 0 and following.after_enqueue < tables[i - 1].commit_end) or (
            i + 2 < len(tables) and tables[i + 2].blocked
        )
        known_late = following.before_enqueue > current.after_pop
        if bool(known_ready) == known_late:
            raise ValueError(f"ambiguous or contradictory boundary after table {i + 1}")
        ready.append(bool(known_ready))
    return ready


def project(tables, ready, allow_consecutive_pairs):
    widths, gaps, second_service = [], [], []
    i = 0
    while i < len(tables):
        can_pair = i < len(ready) and ready[i]
        if can_pair and (allow_consecutive_pairs or not widths or widths[-1] == 1):
            following = tables[i + 1]
            gaps.append((following.manifest_return - tables[i].manifest_return) / 1e6)
            second_service.append((following.manifest_return - following.after_pop) / 1e6)
            widths.append(2)
            i += 2
        else:
            widths.append(1)
            i += 1
    # Single partition, MaxParts=4, a merge folds all five parts into one.
    # All rows from tables preceding the triggering group were already on disk.
    merges = range(4, len(widths), 4)
    old_tables = sum(sum(widths[:i]) for i in merges)
    return dict(pairs=len(gaps), flushes=len(widths), merges=len(merges),
                syncs=2 * (len(widths) + len(merges)), old_tables=old_tables,
                checkpoint_gap_ms=[round(median(gaps), 2), round(max(gaps), 2)] if gaps else [],
                second_service_ms=[round(median(second_service), 2), round(max(second_service), 2)] if gaps else [])


def field_gaps():
    def archive(name):
        return json.loads(gzip.decompress((DIAG / name).read_bytes()))

    # A timestamp before the next enqueue is after a timestamp after this pop.
    # A positive gap proves the second table was unavailable, even with these bounds.
    for window in archive("flush_tail/trace.json.gz")["windows"]:
        tables = window["Trace"]["Tables"]
        assert window["Stats"]["Merges"] == 0
        yield [b["SealedAt"] - a["Start"] for a, b in zip(tables, tables[1:])]
    for name in ("ingest_waits/trace.json.gz", "order_check/bandwidth_trace.json.gz"):
        window = archive(name)["trace"]
        obs = window["Observation"]
        starts = [e["Start"] for e in obs["Worker"] if e["Stage"] == "auto seal"] + [obs["Published"]]
        assert window["Stats"]["Merges"] == 0
        yield [start - commit["Start"] for start, commit in zip(starts[1:], window["Commit"][:-1], strict=True)]


def main():
    record = json.loads((HERE / "high-trace.json").read_bytes())
    table = namedtuple("Table", record["columns"])
    tables = [table(*row) for row in record["tables"]]
    ready = ready_neighbors(tables)
    all_windows = json.loads((DIAG / "ingest_cpu/scenarios-results.json").read_bytes())["windows"]
    high = next(w for w in all_windows if (w["window"], w["case"]) == ("trace-old", "high"))
    assert len(tables) == high["Commits"] and sum(t.blocked for t in tables) == high["BlockedSeals"]
    print("Ready pair starts (first table is 1):", [i for i, ok in enumerate(ready, start=1) if ok])
    baseline = project(tables, [False] * len(ready), False)
    assert baseline["merges"] == high["merges"]
    assert all(record["online_file_syncs"][kind] == baseline["syncs"] // 2 for kind in ("qvp", "manifest"))
    # The fixture touches all series before a table fills. A full block of 2,048
    # can overshoot the threshold by at most three 512-point batches.
    full_rows = ((4 << 20) - 96 * high["Series"]) // 16
    sizes = (full_rows, full_rows + 2048 - high["Batch"])
    policies = [("original", baseline), ("pair when ready", project(tables, ready, True)),
                ("single after pair", project(tables, ready, False))]
    for name, projection in policies:
        old_tables = projection["old_tables"]
        projection["old_rows_per_new_row"] = [round(old_tables * n / high["Checked"], 5) for n in sizes]
        print(name, projection)
    print("Other original timing windows (tables, blocked seals, proven disjoint pairs at least):")
    for w in all_windows:
        if w["window"].startswith(("pair-", "batch-")) and w["window"].endswith("-old"):
            print(w["window"], w["Commits"], w["BlockedSeals"], (w["BlockedSeals"] + 1) // 2)
    print("BDG2017 gap bounds per window (boundaries, min/max ms):")
    for gaps in field_gaps():
        assert min(gaps) > 0
        print(len(gaps), round(min(gaps) / 1e6, 2), round(max(gaps) / 1e6, 2))


if __name__ == "__main__":
    main()
