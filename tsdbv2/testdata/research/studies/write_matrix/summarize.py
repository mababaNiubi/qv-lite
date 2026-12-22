"""Summarize the V2 write matrix: throughput, process CPU, memory and stage cost."""
import argparse
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROFILES = HERE.parent / "write_pprof"
MIB = 1 << 20

spec = importlib.util.spec_from_file_location("wpprof_summarize", PROFILES / "summarize.py")
wpprof = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wpprof)

STAGES = ("admission", "ingest_memtable_and_frame", "ingest_wal_and_publish", "flush",
          "merge", "shared_wal", "background_gc", "driver", "other")
HOT = ("tag_resolve", "memtable_append", "series_index_order", "ordered_rows", "timestamp_sort",
       "frame_add", "wal_append", "windows_file_write", "windows_file_sync", "column_encode",
       "zstd_encode", "merge_advance", "merge_heap_down", "gc_assist", "gc_scan", "slot_alloc")
BLOCK = ("engine.(*DB).reserveBatch", "engine.(*DB).reserveWriteBlock", "engine.(*DB).sealLocked",
         "engine.(*DB).waitWALBudget", "engine.(*dbJournal).append", "engine.(*tableFlush).waitLocked")
UNITS = {"B": 1, "kB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}
TIMES = {"ns": 1, "us": 1e3, "µs": 1e3, "ms": 1e6, "s": 1e9}


def scaled(text, units):
    for suffix, mul in sorted(units.items(), key=lambda kv: -len(kv[0])):
        if text.endswith(suffix) and text[:-len(suffix)]:
            return float(text[:-len(suffix)]) * mul
    return float(text)


def leaf_report(path, units, top=6):
    if not path.is_file():
        return {}
    rows = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = line.split(None, 5)
        if len(fields) != 6:
            continue
        try:
            flat = scaled(fields[0], units)
        except ValueError:
            continue
        if flat > 0:
            rows[fields[5].rsplit("/", 1)[-1]] = rows.get(fields[5].rsplit("/", 1)[-1], 0.0) + flat
    return dict(sorted(rows.items(), key=lambda kv: -kv[1])[:top])



def metrics(case, job):
    points = case["Points"]
    drain = (case["FeedNS"] + case.get("PublishNS", 0) + case["FlushNS"] + case["SyncNS"]) / 1e9
    tables = case["Tables"]
    budget = [t["Reservation"]["Peak"] for t in tables]
    stats = {key: sum(t[key] for t in tables) for key in
             ("Commits", "PartsWritten", "Merges", "PartBytes", "MergeBytes")}
    samples = None
    if job is not None and (job / "cpu-traces.txt").is_file():
        samples = wpprof.summed_samples(job / "cpu-traces.txt")
    row = {
        "folder": job.name if job else "",
        "points": points,
        "feed_s": case["FeedNS"] / 1e9,
        "publish_s": case.get("PublishNS", 0) / 1e9,
        "flush_s": case["FlushNS"] / 1e9,
        "sync_s": case["SyncNS"] / 1e9,
        "drain_s": drain,
        "throughput_10k_s": points / drain / 1e4,
        "cpu_s": case["ProcessCPUNS"] / 1e9,
        "cpu_per_point_us": case["ProcessCPUNS"] / points / 1e3,
        "parallelism": case["ProcessCPUNS"] / 1e9 / drain,
        "alloc_gb": case["AllocBytes"] / 1e9,
        "alloc_objects_m": case["AllocObjects"] / 1e6,
        "alloc_b_per_point": case["AllocBytes"] / points,
        "gcs": case["GCs"],
        "gcs_per_million": case["GCs"] / (points / 1e6),
        "gccpu_frac": case.get("GCCPUFraction", 0),
        "peak_before_mib": case.get("PeakBeforeBytes", 0) / MIB,
        "peak_drain_mib": case.get("PeakDrainBytes", 0) / MIB,
        "peak_growth_mib": (case.get("PeakDrainBytes", 0) - case.get("PeakBeforeBytes", 0)) / MIB,
        "heap_alloc_mib": case.get("HeapAllocAfter", 0) / MIB,
        "heap_inuse_mib": case.get("HeapInuseAfter", 0) / MIB,
        "heap_sys_mib": case.get("SysAfter", 0) / MIB,
        "budget_peak_mib": max(budget) / MIB if budget else 0,
        "budget_peak_sum_mib": sum(budget) / MIB,
        "seal_wait_ms": sum(t.get("SealWaitNS", 0) for t in tables) / 1e6,
        "blocked_seals": sum(t.get("BlockedSeals", 0) for t in tables),
        "stats": stats,
        "write_b_per_point": (stats["PartBytes"] + stats["MergeBytes"]) / points,
        "api_calls": sum(t.get("APICalls", 0) for t in tables),
        "ingest_blocks": sum(t.get("IngestBlocks", 0) for t in tables),
        "wal_frames": sum(t.get("WALFrames", 0) for t in tables),
        "merge_calls_s": [round(x / 1e9, 3) for x in (case.get("MergeCalls") or [])],
        "merge_input_rows_m": [round(x / 1e6, 1) for x in (case.get("MergeInputRows") or [])],
    }
    if samples:
        total = samples["total_ms"]
        row["cpu"] = {
            "total_ms": total,
            "stage_ms": {name: samples["stage_ms"].get(name, 0.0) for name in STAGES},
            "stage_pct": {name: 100 * v / total for name, v in samples["stage_ms"].items()},
            "hot_ms": {name: v for name, v in samples["cumulative_ms"].items() if name in HOT and v},
        }
        row["block_ms"] = wpprof.block_ms(job / "block-cum.txt")
        row["alloc_leaf"] = leaf_report(job / "alloc-cum.txt", UNITS)
        row["mutex_delay"] = leaf_report(job / "mutex-cum.txt", TIMES)
    return row


def load(out, name):
    path = out / name
    return json.loads(path.read_bytes()) if path.is_file() else []


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    out = args.out.resolve()
    report = {"build": json.loads((out / "build.json").read_bytes()), "cases": {}}
    field = out / "field-input.json"
    if field.is_file():
        report["field_input"] = json.loads(field.read_bytes())
    runs = [("profile", row, out / row["folder"]) for row in load(out, "results.json")]
    runs += [("timing", row, out / row["folder"]) for row in load(out, "results-timing.json")]
    runs += [("single", row, out / row["folder"]) for row in load(out, "results-single.json")]
    runs += [("refs", row, out / row["folder"]) for row in load(out, "results-refs.json")]
    for mode, raw, job in runs:
        entry = metrics(raw, job)
        suffix = {"single": "/1pt", "refs": "/refs"}.get(mode, "")
        key = raw["case"] + suffix
        record = report["cases"].setdefault(key, {"points": raw["Points"], "runs": []})
        record["runs"].append({"mode": mode, **entry})
    (out / "matrix-results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    def table(header, rows):
        widths = [max(len(str(r[i])) for r in [header, *rows]) for i in range(len(header))]
        lines = ["| " + " | ".join(f"{v:<{w}}" for v, w in zip(header, widths)) + " |",
                 "|" + "|".join("-" * (w + 2) for w in widths) + "|"]
        lines += ["| " + " | ".join(f"{v:<{w}}" for v, w in zip(row, widths)) + " |" for row in rows]
        print("\n".join(lines))

    print("\n## Drain, CPU and memory (profile run / timing run)\n")
    rows = []
    for case, record in report["cases"].items():
        runs = record["runs"]
        cells = []
        for key, fmt in (("drain_s", "{:.2f}"), ("throughput_10k_s", "{:.0f}"), ("cpu_s", "{:.2f}"),
                         ("cpu_per_point_us", "{:.2f}"), ("peak_drain_mib", "{:.0f}"),
                         ("budget_peak_mib", "{:.0f}"), ("gcs", "{:.0f}"), ("alloc_gb", "{:.2f}"),
                         ("alloc_objects_m", "{:.1f}")):
            cells.append(" / ".join(fmt.format(r[key]) for r in runs))
        rows.append((case, *cells))
    table(("case", "drain s", "kpts/s", "cpu s", "cpu us/pt", "ws MiB", "budget MiB", "GC", "alloc GB", "objs M"), rows)

    print("\n## CPU stage share (sample %, profile run)\n")
    rows = []
    for case, record in report["cases"].items():
        profile = next((r for r in record["runs"] if r["mode"] == "profile" and "cpu" in r), None)
        if profile is None:
            continue
        pct = profile["cpu"]["stage_pct"]
        rows.append((case, *(f"{pct.get(name, 0):.0f}" for name in
                             ("admission", "ingest_memtable_and_frame", "ingest_wal_and_publish",
                              "flush", "merge", "shared_wal", "background_gc")),
                     f"{profile['parallelism']:.2f}"))
    table(("case", "admit", "rows+frame", "wal+publish", "flush", "merge", "shared-wal", "bg-gc", "cpu/wall"), rows)

    print("\n## Foreground blocking (ms, block profile, profile run)\n")
    rows = []
    for case, record in report["cases"].items():
        profile = next((r for r in record["runs"] if r["mode"] == "profile" and "block_ms" in r), None)
        if profile is None:
            continue
        block = profile["block_ms"]
        rows.append((case, *(f"{block.get(name) or 0:.0f}" for name in BLOCK)))
    table(("case", "reserveBatch", "reserveWriteBlock", "sealLocked", "waitWALBudget", "journal.append", "flush.wait"), rows)

    print("\n## Memory shape (MiB, profile run; alloc B per point and GC per million)\n")
    rows = []
    for case, record in report["cases"].items():
        profile = next((r for r in record["runs"] if r["mode"] == "profile"), None)
        if profile is None:
            continue
        rows.append((case, f"{profile['peak_before_mib']:.0f}", f"{profile['peak_drain_mib']:.0f}",
                     f"{profile['peak_growth_mib']:.0f}", f"{profile['heap_alloc_mib']:.0f}",
                     f"{profile['heap_sys_mib']:.0f}", f"{profile['alloc_b_per_point']:.0f}",
                     f"{profile['gcs_per_million']:.1f}", f"{100 * profile['gccpu_frac']:.1f}"))
    table(("case", "ws before", "ws peak", "ws growth", "heap alloc", "heap sys", "alloc B/pt", "GC/M", "gc cpu %"), rows)

    print("\n## Top allocation leaves (profile run)\n")
    for case, record in report["cases"].items():
        profile = next((r for r in record["runs"] if r["mode"] == "profile"), None)
        if profile is None or not profile.get("alloc_leaf"):
            continue
        total = sum(profile["alloc_leaf"].values())
        parts = [f"{name} {value / MIB:.0f}MiB ({100 * value / total:.0f}%)" for name, value in
                 list(profile["alloc_leaf"].items())[:3]]
        print(f"- {case}: " + "; ".join(parts))

    print("\n## Mutex delay leaves over 100ms (profile run)\n")
    for case, record in report["cases"].items():
        profile = next((r for r in record["runs"] if r["mode"] == "profile"), None)
        if profile is None or not profile.get("mutex_delay"):
            continue
        parts = [f"{name} {value / 1e6:.0f}ms" for name, value in profile["mutex_delay"].items() if value >= 100e6]
        print(f"- {case}: " + ("; ".join(parts) if parts else "none over 100ms"))

    print("\n## Online merge per call (input rows M -> wall s, each run)\n")
    for case, record in report["cases"].items():
        lines = []
        for run in record["runs"]:
            rows, calls = run.get("merge_input_rows_m"), run.get("merge_calls_s")
            if rows and calls:
                lines.append(", ".join(f"{r:.1f}M->{c:.2f}s" for r, c in zip(rows, calls)))
        if lines:
            print(f"- {case}: " + " | ".join(lines))


if __name__ == "__main__":
    main()
