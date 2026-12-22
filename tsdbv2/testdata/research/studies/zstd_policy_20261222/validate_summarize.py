#!/usr/bin/env python3
"""Aggregate validation runs (1/8 boundary + skip-window + read path) into validation-summary.json."""

from __future__ import annotations

import json
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[4]
RUN = REPO / "bin/audit/v2-zstd-validate-20261222"
OUT = HERE / "validation-summary.json"

FRAME_KEYS = [
    "files", "file_bytes", "extents", "rows", "frames", "plain_frames", "zstd_frames",
    "raw_frame_bytes", "stored_frame_bytes", "frame_header_bytes", "raw_lt_4k",
    "saving_lt_1_16", "saving_lt_1_8", "saving_lt_1_4",
    "fast_eligible_1_16", "fast_eligible_1_8", "fast_eligible_1_4",
    "first_frames", "first_plain_frames", "first_zstd_frames", "first_raw_bytes", "first_stored_bytes",
    "nonfirst_frames", "saving_stats", "first_saving_stats",
]


def dist(values, nd=4):
    vals = sorted(float(v) for v in values)
    return {"n": len(vals), "median": round(statistics.median(vals), nd),
            "min": round(vals[0], nd), "max": round(vals[-1], nd),
            "values": [round(v, nd) for v in vals]}


def unique(vals):
    return sorted(set(vals))


def load(root, scenario, variant):
    d = root / "online" / scenario / variant
    rows = []
    if d.exists():
        for job in sorted(d.glob("timing-r*")):
            if (job / "result.json").exists():
                rows.append(json.loads((job / "result.json").read_text(encoding="utf-8")))
    rows.sort(key=lambda r: int(r["spec"]["pass"].rsplit("r", 1)[-1]))
    return rows


def frames_total(scenario, variant):
    p = RUN / "online" / scenario / variant / "timing-r1" / "frames.json"
    if not p.exists():
        return None
    t = json.loads(p.read_text(encoding="utf-8"))["total"]
    return {k: t.get(k) for k in FRAME_KEYS if k in t}

def cpu_by_rep(root, scenario, variant):
    """CPU seconds keyed by repetition label, so paired ratios compare the same round."""
    return {
        r["spec"]["pass"]: (r["proc_user_ns"] + r["proc_kernel_ns"]) / 1e9
        for r in load(root, scenario, variant)
    }


def entry(root, scenario, variant):
    rows = load(root, scenario, variant)
    if not rows:
        return None
    sec = lambda key: [r[key] / 1e9 for r in rows]
    cpu = [(r["proc_user_ns"] + r["proc_kernel_ns"]) / 1e9 for r in rows]
    e = {
        "timing_runs": len(rows),
        "wall_s": dist(sec("total_ns")), "feed_s": dist(sec("feed_ns")),
        "flush_s": dist(sec("flush_ns")), "sync_s": dist(sec("sync_ns")),
        "settle_s": dist(sec("settle_ns")), "cpu_s": dist(cpu),
        "cpu_ns_per_point": round(statistics.median(cpu) * 1e9 / rows[0]["points"], 1),
        "seal_wait_s": dist([r["flush_timing"]["seal_wait_ns"] / 1e9 for r in rows]),
        "blocked_seals": unique([r["flush_timing"]["blocked_seals"] for r in rows]),
        "merges": unique([r["stats"]["merges"] for r in rows]),
        "parts_written": unique([r["stats"]["parts_written"] for r in rows]),
        "commits": unique([r["stats"]["commits"] for r in rows]),
        "part_mb": dist([r["stats"]["part_bytes"] / 1e6 for r in rows], 3),
        "merge_mb": dist([r["stats"]["merge_bytes"] / 1e6 for r in rows], 3),
        "written_mb": dist([(r["stats"]["part_bytes"] + r["stats"]["merge_bytes"]) / 1e6 for r in rows], 3),
        "io_write_mb": dist([r["io_total"]["write_bytes"] / 1e6 for r in rows], 2),
        "default_frames": unique([r["default_frames"] for r in rows]),
        "fast_frames": unique([r["fast_frames"] for r in rows]),
        "skipped_frames": unique([r.get("skipped_frames", 0) for r in rows]),
        "high_saving_frames": unique([r.get("high_saving_frames", 0) for r in rows]),
        "checks": unique([r["checks"] for r in rows]),
        "api_checks": unique([r["api_checks"] for r in rows]),
        "check_errors": sum(len(r.get("check_errors", [])) for r in rows),
        "spec": rows[0]["spec"],
    }
    fr = frames_total(scenario, variant)
    if fr is not None:
        e["frames"] = fr
    return e


def compare(root, scenario, base_name, variants):
    base = entry(root, scenario, base_name)
    if not base:
        return None
    out = {}
    for v in variants:
        if v == base_name:
            continue
        e = entry(root, scenario, v)
        if not e:
            continue
        row = {"paired_cpu_ratios": []}
        ratios = []
        pa, pb = cpu_by_rep(root, scenario, v), cpu_by_rep(root, scenario, base_name)
        for rep in sorted(set(pa) & set(pb)):
            if pb[rep]:
                ratios.append(pa[rep] / pb[rep])
        row["paired_cpu_ratios"] = [round(x, 4) for x in ratios]
        row["paired_cpu_median"] = round(statistics.median(ratios), 4) if ratios else None
        for m in ("wall_s", "flush_s", "cpu_s", "part_mb", "merge_mb", "written_mb"):
            bm = base[m]["median"]
            row[m + "_pct"] = round((e[m]["median"] / bm - 1) * 100, 2) if bm else None
        row["default_frames"] = e["default_frames"]
        row["fast_frames"] = e["fast_frames"]
        row["skipped_frames"] = e.get("skipped_frames", [0])
        row["high_saving_frames"] = e.get("high_saving_frames", [0])
        if "frames" in e and "frames" in base:
            row["stored_frame_bytes_pct"] = round((e["frames"]["stored_frame_bytes"] / base["frames"]["stored_frame_bytes"] - 1) * 100, 2)
        out[v] = row
    return out


def read_summary_dir(base):
    out = {}
    for d in sorted(base.glob("*")) if base.exists() else []:
        p = d / "result.json"
        if not p.exists():
            continue
        r = json.loads(p.read_text(encoding="utf-8"))
        base = r["baseline"]
        dbs = {}
        for name, e in r["dbs"].items():
            dbs[name] = {
                "wall_ms": {k: e["wall_ms"][k] for k in ("n", "median_ms", "p95_ms", "min_ms", "max_ms")},
                "cpu_ms": {k: e["cpu_ms"][k] for k in ("n", "median_ms", "p95_ms", "min_ms", "max_ms")},
                "full_query_ms": {k: e["full_query_ms"][k] for k in ("n", "median_ms", "p95_ms", "min_ms", "max_ms")},
                "narrow_query_ms": {k: e["narrow_query_ms"][k] for k in ("n", "median_ms", "p95_ms", "min_ms", "max_ms")},
                "points_per_set": e["points_per_set"],
            }
        b = r["dbs"][base]
        for name, e in dbs.items():
            if name == base:
                continue
            e["wall_median_ratio"] = round(e["wall_ms"]["median_ms"] / b["wall_ms"]["median_ms"], 4)
            e["wall_p95_ratio"] = round(e["wall_ms"]["p95_ms"] / b["wall_ms"]["p95_ms"], 4)
            e["cpu_median_ratio"] = round(e["cpu_ms"]["median_ms"] / b["cpu_ms"]["median_ms"], 4)
            e["cpu_p95_ratio"] = round(e["cpu_ms"]["p95_ms"] / b["cpu_ms"]["p95_ms"], 4)
            bf = b["full_query_ms"]["median_ms"]
            bn = b["narrow_query_ms"]["median_ms"]
            e["full_median_ratio"] = round(e["full_query_ms"]["median_ms"] / bf, 4) if bf else None
            e["narrow_median_ratio"] = round(e["narrow_query_ms"]["median_ms"] / bn, 4) if bn else None
        out[d.name] = {
            "kind": r["kind"], "baseline": base, "reps": r["reps"], "warmup": r["warmup"],
            "frame_cache_bytes": r["frame_cache_bytes"], "cache_note": r["cache_note"],
            "query_summary": r["query_summary"],
            "points_checked": r["points_checked"], "mismatch_total": r["mismatch_total"],
            "consistency_ok": r["consistency_ok"],
            "cold": {k: {"wall_ms": v["wall_ms"]["median_ms"], "cpu_ms": v["cpu_ms"]["median_ms"],
                         "points": v["points_per_set"], "mismatch": v.get("mismatch_queries", 0)} for k, v in r["cold"].items()},
            "dbs": dbs,
        }
    return out


def read_summary(root):
    return read_summary_dir(root / "read")


def main():
    build = json.loads((RUN / "build.json").read_text(encoding="utf-8")) if (RUN / "build.json").exists() else {}
    summary = {
        "baseline": build.get("baseline", "2d82f59ee357a8a98c4cb665c6ae419517cf439d"),
        "run_set": RUN.name,
        "build": build,
        "write": {},
        "compare_d16": {},
        "compare_d8": {},
        "read": {},
        "gates": {},
    }
    online = RUN / "online"
    if online.exists():
        for case_dir in sorted(p for p in online.iterdir() if p.is_dir()):
            scenario = case_dir.name
            variants = []
            for vdir in sorted(p for p in case_dir.iterdir() if p.is_dir()):
                e = entry(RUN, scenario, vdir.name)
                if e:
                    variants.append(vdir.name)
                    summary["write"].setdefault(scenario, {})[vdir.name] = e
            summary["compare_d16"][scenario] = compare(RUN, scenario, "d16", variants) or {}
            if "d8" in variants:
                summary["compare_d8"][scenario] = compare(RUN, scenario, "d8", variants) or {}
    summary["read"] = read_summary(RUN)
    summary["read_repeat"] = read_summary_dir(RUN / "read-repeat")

    # 1/8 full-scenario safety gates (pre-registered): bytes<=1%, Flush not worse, paired CPU <=1.05, zero errors
    gates = {"scenarios": {}, "all_scenario_safe": True}
    for scenario, vs in summary["write"].items():
        if "d16" not in vs or "d8" not in vs:
            continue
        base, d8 = vs["d16"], vs["d8"]
        c = summary["compare_d16"][scenario]["d8"]
        errs = base["check_errors"] + d8["check_errors"]
        g = {
            "written_bytes_pct": c["written_mb_pct"],
            "part_mb_pct": c["part_mb_pct"],
            "merge_mb_pct": c["merge_mb_pct"],
            "flush_pct": c["flush_s_pct"],
            "wall_pct": c["wall_s_pct"],
            "cpu_pct_median_values": c["cpu_s_pct"],
            "paired_cpu_median": c["paired_cpu_median"],
            "seal_wait_d16": base["seal_wait_s"]["median"], "seal_wait_d8": d8["seal_wait_s"]["median"],
            "blocked_d16": base["blocked_seals"], "blocked_d8": d8["blocked_seals"],
            "check_errors": errs,
            "bytes_ok": (c["written_mb_pct"] is not None and c["written_mb_pct"] <= 1.0),
            "flush_ok": (d8["flush_s"]["median"] <= base["flush_s"]["median"]),
            "cpu_ok": (c["paired_cpu_median"] is not None and c["paired_cpu_median"] <= 1.05),
            "errors_ok": errs == 0,
        }
        g["safe"] = g["bytes_ok"] and g["flush_ok"] and g["cpu_ok"] and g["errors_ok"]
        gates["scenarios"][scenario] = g
        if not g["safe"]:
            gates["all_scenario_safe"] = False
    # read path gates (old d16/d8 DBs, two repeats): results identical; a
    # >5% regression must be consistent across both repeats and metrics
    # (median / p95 wall or process CPU) to count as stable.
    for rname, r in summary["read"].items():
        if not rname.endswith("-old"):
            continue
        rep = summary["read_repeat"].get(rname, {})
        for name, e in r["dbs"].items():
            if name == r["baseline"]:
                continue
            re = (rep.get("dbs") or {}).get(name, {})
            m = lambda k: [x for x in (e.get(k), re.get(k)) if x is not None]
            stable_wall_med = len(m("wall_median_ratio")) == 2 and all(x > 1.05 for x in m("wall_median_ratio"))
            stable_wall_p95 = len(m("wall_p95_ratio")) == 2 and all(x > 1.05 for x in m("wall_p95_ratio"))
            stable_cpu_med = len(m("cpu_median_ratio")) == 2 and all(x > 1.05 for x in m("cpu_median_ratio"))
            stable_cpu_p95 = len(m("cpu_p95_ratio")) == 2 and all(x > 1.05 for x in m("cpu_p95_ratio"))
            mism = r["mismatch_total"] + rep.get("mismatch_total", 0)
            ok = mism == 0 and not (stable_wall_med or stable_wall_p95 or stable_cpu_med or stable_cpu_p95)
            gates.setdefault("read", {})[rname + "/" + name] = {
                "repeat1": {k: e.get(k) for k in ("wall_median_ratio", "wall_p95_ratio", "cpu_median_ratio", "cpu_p95_ratio")},
                "repeat2": {k: re.get(k) for k in ("wall_median_ratio", "wall_p95_ratio", "cpu_median_ratio", "cpu_p95_ratio")},
                "stable_wall_median_regression": stable_wall_med, "stable_wall_p95_regression": stable_wall_p95,
                "stable_cpu_median_regression": stable_cpu_med, "stable_cpu_p95_regression": stable_cpu_p95,
                "mismatch_total": mism, "safe": ok,
            }
            if not ok:
                gates["all_scenario_safe"] = False
    summary["gates"] = gates
    OUT.write_bytes((json.dumps(summary, indent=2, ensure_ascii=False) + "\n").encode("utf-8"))
    print("wrote", OUT)


if __name__ == "__main__":
    main()
