#!/usr/bin/env python3
"""Aggregate zstd_policy_20261222 timing, frame and profile results into summary.json."""

from __future__ import annotations

import argparse
import json
import re
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[4]
DEFAULT_RUN = REPO / "bin/audit/v2-zstd-policy-20261222"
LINE_RE = re.compile(r"^\s*([\d.]+)(ms|s)?\s+[\d.]+%\s+[\d.]+%\s+([\d.]+)(ms|s)?\s+[\d.]+%\s+(\S.*)$")
DUR_RE = re.compile(r"Duration: ([\d.]+)(ms|s), Total samples = (\d+)ms")

PROFILE_FUNCTIONS = [
    "zstd.(*doubleFastEncoder).EncodeNoHist",
    "zstd.(*fastEncoder).EncodeNoHist",
    "zstd.(*Encoder).EncodeAll",
    "Table).flushLoop",
    "Table).mergeLoop",
    "Table).ingestLoop",
    "partWriter).emitFrame",
    "partWriter).writeFrame",
    "partStore).compress",
    "columncodec.(*Encoder).Append",
    "archive.(*Image).Write",
    "archive.(*Image).appendTo",
    "archive.(*Store).Append",
    "archive.(*DirectWriter).Write",
    "archive.(*DirectWriter).Commit",
    "os.(*File).Sync",
    "runtime.cgocall",
    "runtime.gcBgMarkWorker",
    "Table).mergePartsWithOptions",
    "partCursor).load",
    "MergeScratch).DecodeMergeColumns",
]

FRAME_KEYS = [
    "files", "file_bytes", "extents", "rows", "frames", "plain_frames", "zstd_frames",
    "raw_frame_bytes", "stored_frame_bytes", "frame_header_bytes", "raw_lt_4k",
    "saving_lt_1_16", "saving_lt_1_8", "saving_lt_1_4",
    "fast_eligible_1_16", "fast_eligible_1_8", "fast_eligible_1_4",
    "first_frames", "first_plain_frames", "first_zstd_frames", "first_raw_bytes", "first_stored_bytes",
    "nonfirst_frames", "nonfirst_plain_frames", "nonfirst_zstd_frames",
    "nonfirst_raw_bytes", "nonfirst_stored_bytes",
    "saving_stats", "first_saving_stats", "nonfirst_saving_stats",
    "stored_over_raw", "file_bytes_per_row", "stored_payload_per_row",
]


def millis(value: str, unit: str | None) -> float:
    if unit == "s":
        return float(value) * 1000.0
    return float(value)


def parse_top(text: str) -> dict[str, tuple[float, float]]:
    out = {}
    for line in text.splitlines():
        m = LINE_RE.match(line)
        if m:
            out[m.group(5).strip()] = (millis(m.group(1), m.group(2)), millis(m.group(3), m.group(4)))
    return out


def profile_summary(root: Path, case: str, variant: str) -> dict | None:
    job = root / "online" / case / variant / "profile"
    p = job / "cpu-cum-all.txt"
    if not p.exists():
        return None
    text = p.read_text(encoding="utf-8", errors="replace")
    header = DUR_RE.search(text)
    parsed = parse_top(text)
    funcs = {}
    for key in PROFILE_FUNCTIONS:
        matches = [(n, v) for n, v in parsed.items() if n.endswith(key)]
        if matches:
            name, (flat, cum) = max(matches, key=lambda item: item[1][1])
            funcs[key] = {"flat_ms": round(flat, 1), "cum_ms": round(cum, 1)}
    total = float(header.group(3)) if header else 0.0
    duration = None
    if header:
        duration = round(float(header.group(1)) / (1000.0 if header.group(2) == "ms" else 1.0), 3)
    shares = {k: round(v["cum_ms"] / total, 4) for k, v in funcs.items()} if total else {}
    zstd_enc = (funcs.get("zstd.(*doubleFastEncoder).EncodeNoHist", {}).get("cum_ms", 0.0)
                + funcs.get("zstd.(*fastEncoder).EncodeNoHist", {}).get("cum_ms", 0.0))
    out = {
        "duration_s": duration,
        "samples_ms": total,
        "functions": funcs,
        "shares_of_samples": shares,
    }
    if total:
        out["zstd_encoder_total_ms"] = round(zstd_enc, 1)
        out["zstd_encoder_share"] = round(zstd_enc / total, 4)
    for name, label in (("zstd-cum.txt", "zstd_focus"), ("flush-cum.txt", "flush_focus"), ("merge-cum.txt", "merge_focus")):
        fp = job / name
        if fp.exists():
            ft = fp.read_text(encoding="utf-8", errors="replace")
            fh = DUR_RE.search(ft)
            out[label] = {"samples_ms": float(fh.group(3)) if fh else None}
    return out


def dist(values: list[float], ndigits: int = 4) -> dict:
    vals = sorted(float(v) for v in values)
    return {
        "n": len(vals),
        "median": round(statistics.median(vals), ndigits),
        "min": round(vals[0], ndigits),
        "max": round(vals[-1], ndigits),
        "values": [round(v, ndigits) for v in values],
    }


def unique(values: list) -> list:
    return sorted(set(values))


def load_timing(root: Path, case: str, variant: str) -> list[dict]:
    d = root / "online" / case / variant
    out = []
    if not d.exists():
        return out
    for job in sorted(d.iterdir()):
        if job.name.startswith("timing-r") and (job / "result.json").exists():
            out.append(json.loads((job / "result.json").read_text(encoding="utf-8")))
    # sort by numeric rep
    out.sort(key=lambda r: int(r["spec"]["pass"].rsplit("r", 1)[-1]))
    return out


def frame_total(root: Path, case: str, variant: str) -> dict | None:
    p = root / "online" / case / variant / "timing-r1" / "frames.json"
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))["total"]


def variant_entry(root: Path, case: str, variant: str) -> dict | None:
    rows = load_timing(root, case, variant)
    if not rows:
        return None
    sec = lambda key: [r[key] / 1e9 for r in rows]
    cpu = [(r["proc_user_ns"] + r["proc_kernel_ns"]) / 1e9 for r in rows]
    entry = {
        "timing_runs": len(rows),
        "spec": rows[0]["spec"],
        "wall_s": dist(sec("total_ns")),
        "feed_s": dist(sec("feed_ns")),
        "flush_s": dist(sec("flush_ns")),
        "sync_s": dist(sec("sync_ns")),
        "settle_s": dist(sec("settle_ns")),
        "cpu_s": dist(cpu),
        "cpu_ns_per_point": round(statistics.median(cpu) * 1e9 / rows[0]["points"], 1),
        "ingest_busy_s": dist([r["ingest"]["busy_ns"] / 1e9 for r in rows]),
        "ingest_wal_write_s": dist([r["ingest"]["wal_write_ns"] / 1e9 for r in rows]),
        "wal_payload_mb": dist([r["ingest"]["wal_payload_bytes"] / 1e6 for r in rows]),
        "merges": unique([r["stats"]["merges"] for r in rows]),
        "parts_written": unique([r["stats"]["parts_written"] for r in rows]),
        "commits": unique([r["stats"]["commits"] for r in rows]),
        "part_mb": dist([r["stats"]["part_bytes"] / 1e6 for r in rows], 3),
        "merge_mb": dist([r["stats"]["merge_bytes"] / 1e6 for r in rows], 3),
        "written_mb": dist([(r["stats"]["part_bytes"] + r["stats"]["merge_bytes"]) / 1e6 for r in rows], 3),
        "io_write_mb": dist([r["io_total"]["write_bytes"] / 1e6 for r in rows], 2),
        "io_read_mb": dist([r["io_total"]["read_bytes"] / 1e6 for r in rows], 2),
        "seal_wait_s": dist([r["flush_timing"]["seal_wait_ns"] / 1e9 for r in rows]),
        "blocked_seals": unique([r["flush_timing"]["blocked_seals"] for r in rows]),
        "queue_wait_s": dist([r["flush_timing"]["queue_wait_ns"] / 1e9 for r in rows]),
        "commit_max_s": dist([r["flush_timing"]["commit_max_ns"] / 1e9 for r in rows]),
        "commit_total_s": dist([r["flush_timing"]["commit_total_ns"] / 1e9 for r in rows]),
        "default_frames": unique([r["default_frames"] for r in rows]),
        "fast_frames": unique([r["fast_frames"] for r in rows]),
        "checks": unique([r["checks"] for r in rows]),
        "api_checks": unique([r["api_checks"] for r in rows]),
        "row_count": unique([r["row_count"] for r in rows]),
        "check_errors": sum(len(r.get("check_errors", [])) for r in rows),
        "alloc_gb": dist([(r["mem_after"]["total_alloc"] - r["mem_before"]["total_alloc"]) / 1e9 for r in rows]),
        "gc_count": dist([r["mem_after"]["num_gc"] - r["mem_before"]["num_gc"] for r in rows], 0),
        "peak_working_set_mb": dist([r["peak_ws_bytes"] / 1e6 for r in rows], 1),
    }
    if rows[0].get("field_header_tags"):
        entry["field_header_tags"] = rows[0]["field_header_tags"]
        entry["active_series"] = rows[0]["active_series"]
        entry["field_file_bytes"] = rows[0]["field_file_bytes"]
    frames = frame_total(root, case, variant)
    if frames is not None:
        entry["frames"] = {k: frames.get(k) for k in FRAME_KEYS if k in frames}
        # verify all timing reps produced the same frame totals
        all_frame_maps = []
        for job in sorted((root / "online" / case / variant).glob("timing-r*/frames.json")):
            data = json.loads(job.read_text(encoding="utf-8"))["total"]
            all_frame_maps.append({k: data.get(k) for k in FRAME_KEYS if k in data})
        entry["frames_consistent_across_reps"] = all(m == all_frame_maps[0] for m in all_frame_maps) if all_frame_maps else None
        entry["frames_reps"] = len(all_frame_maps)
    prof = profile_summary(root, case, variant)
    if prof is not None:
        entry["profile"] = prof
    return entry


def ratio(new: float, base: float) -> float | None:
    return round(new / base, 4) if base else None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", nargs="?", type=Path, default=DEFAULT_RUN)
    parser.add_argument("-o", "--out", type=Path, default=HERE / "summary.json")
    args = parser.parse_args()
    root = args.run.resolve()
    build = {}
    if (root / "build.json").exists():
        build = json.loads((root / "build.json").read_text(encoding="utf-8"))
    field_input = {}
    if (root / "field-input.json").exists():
        field_input = json.loads((root / "field-input.json").read_text(encoding="utf-8"))
    # field-input.json is written from the actual PAN1 header by the probe and is
    # authoritative; build.json may still hold the pre-run estimate (e.g. 1552 tags).
    if field_input and isinstance(build, dict):
        build["field_input"] = field_input
    summary = {
        "baseline": build.get("baseline", "2d82f59ee357a8a98c4cb665c6ae419517cf439d"),
        "study": "zstd_policy_20261222",
        "run_set": root.name,
        "build": build,
        "field_input": field_input,
        "cases": {},
        "comparisons": {},
    }
    online = root / "online"
    if online.exists():
        for case_dir in sorted(p for p in online.iterdir() if p.is_dir()):
            case = case_dir.name
            variants = {}
            for variant_dir in sorted(p for p in case_dir.iterdir() if p.is_dir()):
                entry = variant_entry(root, case, variant_dir.name)
                if entry:
                    variants[variant_dir.name] = entry
            if not variants:
                continue
            first_spec = dict(next(iter(variants.values()))["spec"])
            for k in ("pass", "profile", "variant"):
                first_spec.pop(k, None)
            summary["cases"][case] = {"spec": first_spec, "variants": variants}
            base = variants.get("d16")
            if base:
                comps = {}
                for name, v in variants.items():
                    if name == "d16":
                        continue
                    row = {}
                    for metric in ("wall_s", "feed_s", "flush_s", "cpu_s", "part_mb", "merge_mb",
                                   "written_mb", "io_write_mb", "seal_wait_s", "queue_wait_s"):
                        row[metric + "_ratio"] = ratio(v[metric]["median"], base[metric]["median"])
                        row[metric + "_pct"] = (
                            round((v[metric]["median"] / base[metric]["median"] - 1.0) * 100.0, 2)
                            if base[metric]["median"] else None
                        )
                    row["default_frames"] = v["default_frames"]
                    row["fast_frames"] = v["fast_frames"]
                    if "frames" in v and "frames" in base:
                        row["stored_frame_bytes_pct"] = round(
                            (v["frames"]["stored_frame_bytes"] / base["frames"]["stored_frame_bytes"] - 1.0) * 100.0, 2)
                        row["raw_frame_bytes_pct"] = round(
                            (v["frames"]["raw_frame_bytes"] / base["frames"]["raw_frame_bytes"] - 1.0) * 100.0, 2)
                    comps[name] = row
                summary["comparisons"][case] = comps
    args.out.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print("wrote", args.out)


if __name__ == "__main__":
    main()
