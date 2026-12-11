"""Collect the lever runs: table density, tag handles and budget interaction."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
AUDIT = HERE.parents[3] / "bin/audit"
RUNS = {
    "m32-120m-default": "v2-merge-steady-120m/high",
    "m32-120m-no-merge": "v2-merge-steady-120m/high-no-merge",
    "m64-120m": "v2-eval-120m-m64/high",
    "m128-120m": "v2-eval-120m-m128/high",
    "m64-60m": "v2-eval-60m-m64/high",
    "m64-60m-budget64": "v2-eval-60m-m64-budget/high-budget",
    "m32-60m-tags-a": "v2-merge-steady-60m/high-3",
    "m32-60m-tags-b": "v2-merge-steady-60m/high-4",
    "m32-60m-tags-c": "v2-merge-steady-60m/high-5",
    "m32-60m-tags-d": "v2-merge-steady-60m/high-6",
    "m32-60m-zstdfast-a": "v2-eval-zstd-fast-60m/high-zstdfast",
    "m32-60m-zstdfast-b": "v2-eval-zstd-fast-60m/high-zstdfast-2",
    "m32-60m-refs-a": "v2-eval-handles-60m/high-refs",
    "m32-60m-refs-b": "v2-eval-handles-60m/high-refs-2",
    "m32-60m-refs-writers": "v2-eval-handles-60m/high-writers-refs",
}


def row(path):
    result = json.loads((path / "result.json").read_text(encoding="utf-8"))
    table = result["Tables"][0]
    drain = (result["FeedNS"] + result.get("PublishNS", 0) + result["FlushNS"] + result["SyncNS"]) / 1e9
    points = result["Points"]
    return {
        "points": points,
        "writers": result["Writers"],
        "drain_s": round(drain, 2),
        "throughput_m_s": round(points / drain / 1e6, 2),
        "process_cpu_us_per_point": round(result["ProcessCPUNS"] / points / 1e3, 2),
        "peak_working_set_mib": round(result["PeakDrainBytes"] / 2**20),
        "alloc_b_per_point": round(result["AllocBytes"] / points, 1),
        "alloc_objects_m": round(result["AllocObjects"] / 1e6, 2),
        "gcs": result["GCs"],
        "part_bytes": table["PartBytes"],
        "commits": table["Commits"],
        "merges": table["Merges"],
        "merge_wall_s": [round(x / 1e9, 2) for x in result.get("MergeCalls") or []],
        "merge_input_rows_m": [round(x / 1e6, 1) for x in result.get("MergeInputRows") or []],
    }


def main():
    report = {}
    for name, relative in RUNS.items():
        path = AUDIT / relative
        if not path.is_dir():
            raise SystemExit(f"missing run: {path}")
        report[name] = row(path)
    (HERE / "lever-results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for name, r in report.items():
        print(f"{name:22s} {r['points'] // 1000000:3d}M {r['drain_s']:6.2f}s {r['throughput_m_s']:5.2f}M/s "
            f"{r['process_cpu_us_per_point']:4.2f}us/pt ws {r['peak_working_set_mib']:4d}MiB "
            f"commits {r['commits']:3d} merges {r['merges']} {r['merge_wall_s']}")


if __name__ == "__main__":
    main()
