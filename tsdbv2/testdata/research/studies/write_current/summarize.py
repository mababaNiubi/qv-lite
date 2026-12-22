#!/usr/bin/env python3
"""Aggregate the kept timing/frame results and CPU-profile attribution into summary.json."""

from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[4]
DEFAULT_RUNS = [
    REPO / "bin/audit/v2-write-current-20261222",
    REPO / "bin/audit/v2-write-current-final-20261222",
]
PROFILE_RUN = DEFAULT_RUNS[0]
PROFILE_FUNCTIONS = [
    "Database).WriteFloatBatch",
    "Database).WriteFloatBatchRefs",
    "seriesCatalog).resolve",
    "Table).ingestLoop",
    "Table).appendBatch",
    "Table).appendWALBlock",
    "memtable.(*Table).Append",
    "memtable.(*Table).Publish",
    "Table).flushLoop",
    "Table).writeMemtableParts",
    "Table).encodeMemtable",
    "partWriter).addMemRows",
    "partWriter).emitFrame",
    "partStore).compress",
    "zstd.(*Encoder).EncodeAll",
    "zstd.(*doubleFastEncoder).EncodeNoHist",
    "zstd.(*fastEncoder).EncodeNoHist",
    "columncodec.(*Encoder).Append",
    "columncodec.(*Encoder).appendTile",
    "qvp.(*Group).AddWords",
    "archive.(*Image).Write",
    "archive.(*Image).appendTo",
    "archive.(*Store).Append",
    "archive.(*DirectWriter).Write",
    "archive.(*DirectWriter).Commit",
    "io.CopyN",
    "os.(*File).Sync",
    "Table).mergeLoop",
    "Table).mergePartsWithOptions",
    "mergeRowsCancelable",
    "partCursor).load",
    "mergeOutput).add",
    "mergeOutput).flush",
    "MergeScratch).DecodeMergeColumns",
    "runtime.gcBgMarkWorker",
    "runtime.cgocall",
    "runtime.asyncPreempt",
    "runtime.runqgrab.osyield.func1",
    "runtime.memmove",
]
LINE_RE = re.compile(r"^\s*([\d.]+)(ms|s)?\s+[\d.]+%\s+[\d.]+%\s+([\d.]+)(ms|s)?\s+[\d.]+%\s+(\S.*)$")


def millis(value: str, unit: str | None) -> int:
    return int(round(float(value) * 1000)) if unit == "s" else int(round(float(value)))


def parse_top(text: str) -> dict[str, tuple[int, int]]:
    out = {}
    for line in text.splitlines():
        m = LINE_RE.match(line)
        if m:
            out[m.group(5).strip()] = (millis(m.group(1), m.group(2)), millis(m.group(3), m.group(4)))
    return out


def run_pprof(exe: Path, profile: Path, focus: str | None = None, count: int = 700) -> str:
    args = ["go", "tool", "pprof", "-top", "-cum", "-nodecount=" + str(count), "-unit=ms"]
    if focus:
        args.append("-focus=" + focus)
    args += [str(exe), str(profile)]
    proc = subprocess.run(args, cwd=REPO, text=True, capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip())
    return proc.stdout


def profile_summary(root: Path, mode: str, case: str, pass_name: str = "profile") -> dict | None:
    job = root / mode / case / pass_name
    profile = job / "cpu.pprof"
    exe = root / "write-current.test.exe"
    if not profile.exists() or not exe.exists():
        return None
    cum_path = job / "cpu-cum-all.txt"
    if cum_path.exists() and cum_path.stat().st_mtime >= profile.stat().st_mtime:
        text = cum_path.read_text(encoding="utf-8")
    else:
        text = run_pprof(exe, profile)
        cum_path.write_text(text, encoding="utf-8")
    header = re.search(r"Duration: ([\d.]+)(ms|s), Total samples = (\d+)ms", text)
    parsed = parse_top(text)
    funcs = {}
    for key in PROFILE_FUNCTIONS:
        matches = [(n, v) for n, v in parsed.items() if n.endswith(key)]
        if matches:
            name, (flat, cum) = max(matches, key=lambda item: item[1][1])
            funcs[key] = {"flat_ms": flat, "cum_ms": cum}
    focus_ms = {}
    for label, expr, target in [
        ("ingest", r"Table\)\.ingestLoop", "Table).ingestLoop"),
        ("flush", r"Table\)\.flushLoop", "Table).flushLoop"),
        ("merge", r"Table\)\.mergeLoop", "Table).mergeLoop"),
        ("gc", r"gcBgMarkWorker", "runtime.gcBgMarkWorker"),
    ]:
        focus_path = job / (label + "-focus.txt")
        if focus_path.exists() and focus_path.stat().st_mtime >= profile.stat().st_mtime:
            out = focus_path.read_text(encoding="utf-8")
        else:
            out = run_pprof(exe, profile, focus=expr, count=250)
            focus_path.write_text(out, encoding="utf-8")
        fp = parse_top(out)
        focus_ms[label] = max((v[1] for n, v in fp.items() if n.endswith(target)), default=0)
    feed_ms = 0
    for name, v in parsed.items():
        if name.startswith("github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine.TestWriteCurrentProbe.func1"):
            feed_ms = max(feed_ms, v[1])
    total = int(header.group(3)) if header else sum(v["cum_ms"] for v in funcs.values())
    duration = None
    if header:
        duration = float(header.group(1)) / (1000.0 if header.group(2) == "ms" else 1.0)
    out = {
        "source": str(root.name),
        "duration_s": duration,
        "samples_ms": total,
        "focus_ms": {"feed": feed_ms, **focus_ms},
        "functions": funcs,
        "shares_of_samples": {},
    }
    for k, v in out["focus_ms"].items():
        if total:
            out["shares_of_samples"][k] = round(v / total, 4)
    return out


def dist(values: list[float]) -> dict:
    return {
        "n": len(values),
        "median": round(statistics.median(values), 4),
        "min": round(min(values), 4),
        "max": round(max(values), 4),
        "values": [round(v, 4) for v in values],
    }


def load_timing(root: Path, mode: str, case: str, prefix: str = "timing") -> list[dict]:
    d = root / mode / case
    if not d.exists():
        return []
    out = []
    for job in sorted(d.iterdir()):
        if job.name.startswith(prefix) and (job / "result.json").exists():
            out.append(json.loads((job / "result.json").read_text(encoding="utf-8")))
    return out


def online_entry(roots: list[Path], case: str) -> dict | None:
    rows = []
    for root in roots:
        rows += load_timing(root, "online", case)
    if not rows:
        return None
    spec = rows[0]["spec"]
    seconds = lambda key: [r[key] / 1e9 for r in rows]
    cpu = [(r["proc_user_ns"] + r["proc_kernel_ns"]) / 1e9 for r in rows]
    entries = {
        "spec": spec,
        "points": rows[0]["points"],
        "series": rows[0]["series"],
        "timing_runs": len(rows),
        "wall_s": dist(seconds("total_ns")),
        "feed_s": dist(seconds("feed_ns")),
        "flush_s": dist(seconds("flush_ns")),
        "sync_s": dist(seconds("sync_ns")),
        "settle_s": dist(seconds("settle_ns")),
        "cpu_s": dist(cpu),
        "cpu_ns_per_point": round(statistics.median(cpu) * 1e9 / rows[0]["points"], 1),
        "ingest_busy_s": dist([r["ingest"]["busy_ns"] / 1e9 for r in rows]),
        "ingest_wal_write_s": dist([r["ingest"]["wal_write_ns"] / 1e9 for r in rows]),
        "wal_payload_mb": dist([r["ingest"]["wal_payload_bytes"] / 1e6 for r in rows]),
        "merges": sorted(set(r["stats"]["merges"] for r in rows)),
        "parts_written": sorted(set(r["stats"]["parts_written"] for r in rows)),
        "part_mb": dist([r["stats"]["part_bytes"] / 1e6 for r in rows]),
        "merge_mb": dist([r["stats"]["merge_bytes"] / 1e6 for r in rows]),
        "io_write_mb": dist([r["io_total"]["write_bytes"] / 1e6 for r in rows]),
        "io_read_mb": dist([r["io_total"]["read_bytes"] / 1e6 for r in rows]),
        "seal_wait_s": dist([r["flush_timing"]["seal_wait_ns"] / 1e9 for r in rows]),
        "blocked_seals": sorted(set(r["flush_timing"]["blocked_seals"] for r in rows)),
        "queue_wait_s": dist([r["flush_timing"]["queue_wait_ns"] / 1e9 for r in rows]),
        "commit_max_s": dist([r["flush_timing"]["commit_max_ns"] / 1e9 for r in rows]),
        "commit_total_s": dist([r["flush_timing"]["commit_total_ns"] / 1e9 for r in rows]),
        "heap_mb": dist([r["mem_after"]["heap_alloc"] / 1e6 for r in rows]),
        "alloc_gb": dist([(r["mem_after"]["total_alloc"] - r["mem_before"]["total_alloc"]) / 1e9 for r in rows]),
        "gc_count": dist([r["mem_after"]["num_gc"] - r["mem_before"]["num_gc"] for r in rows]),
        "peak_working_set_mb": dist([r["peak_ws_bytes"] / 1e6 for r in rows]),
        "checks": rows[0]["checks"],
        "check_errors": sum(len(r.get("check_errors", [])) for r in rows),
    }
    frames_path = PROFILE_RUN / "online" / case / "timing-r1" / "frames.json"
    if frames_path.exists():
        entries["frames"] = json.loads(frames_path.read_text(encoding="utf-8"))["total"]
    return entries


def flush_entry(roots: list[Path], shape: str, variant: str) -> dict | None:
    rows = []
    frames = None
    frames_job = variant + "-r1" if variant.endswith("-timing") else variant
    for root in roots:
        for r in load_timing(root, "flush", shape, variant):
            rows.append(r)
        fp = root / "flush" / shape / frames_job / "frames.json"
        if frames is None and fp.exists():
            frames = json.loads(fp.read_text(encoding="utf-8"))["total"]
    if not rows:
        return None
    out = {
        "spec": rows[0]["spec"],
        "points": rows[0]["points"],
        "timing_runs": len(rows),
        "flush_s": dist([r["flush_ns"] / 1e9 for r in rows]),
        "cpu_s": dist([(r["proc_user_ns"] + r["proc_kernel_ns"]) / 1e9 for r in rows]),
        "encode_s": dist([(r["commits"][0]["parts_written_ns"] - r["commits"][0]["sealed_ns"]) / 1e9 for r in rows]),
        "archive_s": dist([(r["commits"][0]["parts_renamed_ns"] - r["commits"][0]["parts_written_ns"]) / 1e9 for r in rows]),
        "manifest_s": dist([(r["commits"][0]["manifest_ns"] - r["commits"][0]["parts_renamed_ns"]) / 1e9 for r in rows]),
        "wal_truncate_s": dist([(r["commits"][0]["truncated_ns"] - r["commits"][0]["snapshot_ns"]) / 1e9 for r in rows]),
        "io_write_mb": dist([r["io_total"]["write_bytes"] / 1e6 for r in rows]),
        "io_read_mb": dist([r["io_total"]["read_bytes"] / 1e6 for r in rows]),
    }
    if frames:
        out["frames"] = frames
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="*", type=Path, default=DEFAULT_RUNS)
    parser.add_argument("-o", "--out", type=Path, default=HERE / "summary.json")
    args = parser.parse_args()
    roots = [p.resolve() for p in args.runs]
    summary = {
        "baseline": "2d82f59ee357a8a98c4cb665c6ae419517cf439d",
        "profile_run": PROFILE_RUN.name,
        "run_sets": [r.name for r in roots],
        "online": {},
        "flush": {},
    }
    for root in roots:
        d = root / "online"
        if not d.exists():
            continue
        for case_dir in sorted(p for p in d.iterdir() if p.is_dir()):
            entry = online_entry(roots, case_dir.name)
            if entry:
                entry["profile"] = profile_summary(PROFILE_RUN, "online", case_dir.name)
                summary["online"][case_dir.name] = entry
        fd = root / "flush"
        if not fd.exists():
            continue
        for shape_dir in sorted(p for p in fd.iterdir() if p.is_dir()):
            variants = {}
            for variant in ("w0-timing", "w4-timing", "plain-timing", "w0-profile"):
                entry = flush_entry(roots, shape_dir.name, variant)
                if entry:
                    if variant == "w0-profile":
                        # Attach the profile from the first run set, which has the cleaner wall window.
                        p = profile_summary(PROFILE_RUN, "flush", shape_dir.name, "w0-profile")
                        if p:
                            entry["profile"] = p
                    variants[variant] = entry
            summary["flush"][shape_dir.name] = variants
    args.out.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print("wrote", args.out)


if __name__ == "__main__":
    main()
