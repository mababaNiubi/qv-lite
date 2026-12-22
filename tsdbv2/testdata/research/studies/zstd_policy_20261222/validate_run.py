#!/usr/bin/env python3
"""Validation runs for zstd_policy_20261222 (1/8 boundary + skip-window prototype).

Uses go test -overlay only; production files are not edited. Raw results go to
bin/audit/v2-zstd-validate-20261222/; old v2-zstd-policy-20261222 data is read
only (retained DBs for the read-path test) and never overwritten.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[4]
ENGINE = REPO / "tsdbv2/internal/engine"
DEFAULT_OUT = REPO / "bin/audit/v2-zstd-validate-20261222"
OLD_RUN = REPO / "bin/audit/v2-zstd-policy-20261222"
FIELD_PATH = REPO / "bin/audit/write-pprof-20m-139d581/field-20m.bin"
DAY_NS = 24 * 3600 * 1_000_000_000

VARIANTS = {
    "d16": {"fast_denom": 16, "skip_window": 0, "first_fast": False},
    "d8": {"fast_denom": 8, "skip_window": 0, "first_fast": False},
    "d8-skip4": {"fast_denom": 8, "skip_window": 4, "first_fast": False},
    "d8-skip16": {"fast_denom": 8, "skip_window": 16, "first_fast": False},
}

SCENARIOS = {
    "high-noise-60m": {"shape": "high", "value": "noise", "precision": 0, "points": 60_000_000,
                       "disable_merge": False, "maxparts": 32},
    "high-noise-nomerge": {"shape": "high", "value": "noise", "precision": 0, "points": 20_000_000,
                           "disable_merge": True, "maxparts": 32},
    "high-noise": {"shape": "high", "value": "noise", "precision": 0, "points": 20_000_000,
                   "disable_merge": False, "maxparts": 32},
    "mixed": {"shape": "high", "value": "mixed", "precision": 0, "points": 20_000_000,
              "disable_merge": False, "maxparts": 32, "mix_seg": 50},
    "dense-p60s": {"shape": "dense", "value": "dec2", "precision": 2, "points": 20_000_000,
                   "disable_merge": False, "maxparts": 32, "partition_interval_ns": 60_000_000_000},
    "high-dec2-p100ms": {"shape": "high", "value": "dec2", "precision": 2, "points": 20_000_000,
                         "disable_merge": False, "maxparts": 32, "partition_interval_ns": 100_000_000},
    "field": {"shape": "field", "value": "field", "precision": 0, "points": 20_000_000,
              "disable_merge": False, "maxparts": 32, "partition_interval_ns": 31 * DAY_NS,
              "field_path": str(FIELD_PATH)},
    "dense-dec2": {"shape": "dense", "value": "dec2", "precision": 2, "points": 20_000_000,
                   "disable_merge": False, "maxparts": 32},
}

GROUPS = {
    "boundary": [
        ("high-noise-60m", ["d16", "d8"], 3),
        ("mixed", ["d16", "d8", "d8-skip4", "d8-skip16"], 3),
        ("dense-p60s", ["d16", "d8"], 3),
    ],
    "skip": [
        ("high-noise-nomerge", ["d16", "d8", "d8-skip4", "d8-skip16"], 3),
        ("high-noise", ["d16", "d8", "d8-skip4", "d8-skip16"], 3),
        ("field", ["d16", "d8", "d8-skip4", "d8-skip16"], 2),
        ("dense-dec2", ["d16", "d8", "d8-skip4", "d8-skip16"], 2),
        ("mixed", ["d16", "d8", "d8-skip4", "d8-skip16"], 3),
    ],
    "extra": [
        ("high-dec2-p100ms", ["d16", "d8"], 3),
    ],
}

KEEP_DB_CASES = {"high-noise-nomerge", "field"}


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_part_writer_overlay(src: Path, dest: Path) -> None:
    """Generate overlay part_writer.go from current production source.

    d8 threshold (researchFastSaveDenom) + skip-window prototype state machine +
    counters. Defaults (denom=16, skip=0, firstFast=false) are identical to
    current production behavior.
    """
    text = src.read_text(encoding="utf-8")
    original = text

    def rep(old: str, new: str) -> None:
        nonlocal text
        if text.count(old) != 1:
            raise SystemExit(f"part_writer overlay anchor count {text.count(old)} != 1:\n{old!r}")
        text = text.replace(old, new, 1)

    rep('\t"fmt"\n\n\t"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"',
        '\t"fmt"\n\t"sync/atomic"\n\n\t"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"')
    rep('type partWriter struct {',
        '// 研究 overlay 注入的阈值/跳过窗口变量与计数（默认值与生产行为一致）。\n'
        'var (\n'
        '\tresearchFastSaveDenom    = 16\n'
        '\tresearchFastFirstFrame   = false\n'
        '\tresearchSkipWindow       = 0\n'
        '\tresearchDefaultFrames    atomic.Uint64\n'
        '\tresearchFastFrames       atomic.Uint64\n'
        '\tresearchSkippedFrames    atomic.Uint64\n'
        '\tresearchHighSavingFrames atomic.Uint64\n'
        ')\n\n'
        'type partWriter struct {')
    # add skipLeft field right after the fastFrame field in the struct
    marker = '\tfastFrame      bool'
    idx = text.find(marker)
    if idx < 0:
        raise SystemExit("fastFrame struct field not found")
    line_end = text.find('\n', idx)
    text = text[:line_end + 1] + '\tskipLeft       int\n' + text[line_end + 1:]
    # skip-window direct-plain path + optional first-frame fast, inserted before pw.frames++
    rep('\tpw.frames++',
        '\tif pw.skipLeft > 0 && pw.pool == nil && researchSkipWindow > 0 {\n'
        '\t\tpw.frames++\n'
        '\t\tresearchSkippedFrames.Add(1)\n'
        '\t\thdr := qvp.FrameHeader(pw.raw, pw.raw, qvp.PlainFrame)\n'
        '\t\tpw.compLens = append(pw.compLens, int32(len(pw.raw)))\n'
        '\t\tpw.write(hdr[:])\n'
        '\t\tpw.write(pw.raw)\n'
        '\t\tpw.raw = pw.raw[:0]\n'
        '\t\tpw.skipLeft--\n'
        '\t\treturn\n'
        '\t}\n'
        '\tfirst := pw.frames == 0\n'
        '\tif first && researchFastFirstFrame {\n'
        '\t\tpw.fastFrame = true\n'
        '\t}\n'
        '\tpw.frames++')
    rep('\tpw.fastFrame = len(raw) >= 4<<10 && len(raw)-len(comp) < len(raw)/16\n',
        '\tusedFast := pw.fastFrame\n'
        '\tif usedFast {\n'
        '\t\tresearchFastFrames.Add(1)\n'
        '\t} else {\n'
        '\t\tresearchDefaultFrames.Add(1)\n'
        '\t}\n'
        '\tlow := len(raw) >= 4<<10 && len(raw)-len(comp) < len(raw)/researchFastSaveDenom\n'
        '\tif !low {\n'
        '\t\tresearchHighSavingFrames.Add(1)\n'
        '\t}\n'
        '\tif researchSkipWindow > 0 {\n'
        '\t\tswitch {\n'
        '\t\tcase usedFast && low:\n'
        '\t\t\tpw.fastFrame = true\n'
        '\t\t\tpw.skipLeft = researchSkipWindow\n'
        '\t\tcase usedFast:\n'
        '\t\t\tpw.fastFrame = false\n'
        '\t\t\tpw.skipLeft = 0\n'
        '\t\tdefault:\n'
        '\t\t\tpw.fastFrame = low\n'
        '\t\t\tpw.skipLeft = 0\n'
        '\t\t}\n'
        '\t} else {\n'
        '\t\tpw.fastFrame = low\n'
        '\t}\n')
    if text == original:
        raise SystemExit("overlay generation made no change")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(text, encoding="utf-8")


def base_spec(scenario: str, variant: str, rep: int, extra: dict | None = None) -> dict:
    sc = dict(SCENARIOS[scenario])
    spec = {
        "name": scenario,
        "variant": variant,
        "pass": f"timing-r{rep}",
        "mode": "online",
        "shape": sc["shape"],
        "value": sc["value"],
        "points": sc["points"],
        "precision": sc["precision"],
        "workers": 0,
        "nocompress": False,
        "disable_merge": sc.get("disable_merge", False),
        "handles": False,
        "maxparts": sc["maxparts"],
        "memtable_bytes": 32 << 20,
        "batch": 512,
        "profile": False,
        "sync": "synced",
        "partition_interval_ns": sc.get("partition_interval_ns", 0),
        "field_path": sc.get("field_path", ""),
        "mix_seg": sc.get("mix_seg", 0),
        "first_fast": VARIANTS[variant]["first_fast"],
        "fast_denom": VARIANTS[variant]["fast_denom"],
        "skip_window": VARIANTS[variant]["skip_window"],
    }
    if extra:
        spec.update(extra)
    return spec


def parse_frames(job: Path, keep_db: bool) -> None:
    fp = job / "frames.json"
    if fp.exists():
        return
    db = job / "db"
    if not db.exists():
        print(f"warning: no db in {job}", file=sys.stderr)
        return
    sys.path.insert(0, str(HERE))
    from frames import analyze_db
    frames = analyze_db(db)
    fp.write_text(json.dumps(frames, indent=2) + "\n", encoding="utf-8")
    if not keep_db:
        shutil.rmtree(db, ignore_errors=True)


def build(exe: Path, overlay: Path, out: Path, env: dict, force: bool) -> None:
    if not force and exe.exists():
        return
    print("building validation probe binary ...", flush=True)
    proc = subprocess.run(
        ["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
         "-c", "-o", str(exe), "./tsdbv2/internal/engine"],
        cwd=REPO, env=env, text=True, capture_output=True,
    )
    if proc.returncode != 0:
        print(proc.stdout[-5000:], file=sys.stderr)
        print(proc.stderr[-5000:], file=sys.stderr)
        raise SystemExit("build failed")
    meta = {
        "baseline": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=REPO).strip(),
        "go": subprocess.check_output(["go", "version"], text=True, cwd=REPO).strip(),
        "platform": platform.platform(),
        "gomaxprocs": 4, "gogc": 100, "gomemlimit": "off",
        "part_writer_source_sha256": sha256(ENGINE / "part_writer.go"),
        "validate_probe_sha256": sha256(HERE / "validate_probe_test.go.in"),
        "validate_read_probe_sha256": sha256(HERE / "validate_read_test.go.in"),
        "overlay_part_writer_sha256": sha256(overlay),
        "variants": VARIANTS,
        "groups": {k: [(c, vs, r) for c, vs, r in v] for k, v in GROUPS.items()},
    }
    (out / "build.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")


def run_write(args, out: Path, exe: Path, env: dict) -> None:
    all_jobs = []
    groups = [args.group] if args.group != "all" else ["boundary", "skip", "extra"]
    for group in groups:
        for scenario, variants, reps in GROUPS[group]:
            if args.cases and scenario not in args.cases:
                continue
            for rep in range(1, reps + 1):
                all_jobs.append({"group": group, "scenario": scenario, "variants": variants, "reps": reps, "rep": rep})
    # interleave: for each rep, rotate scenario order and variant order; group runs in given order
    jobs = []
    for group in groups:
        rows = [j for j in all_jobs if j["group"] == group]
        reps_max = max([j["reps"] for j in rows], default=0)
        scenarios = []
        for j in rows:
            if j["scenario"] not in scenarios:
                scenarios.append(j["scenario"])
        for rep in range(1, reps_max + 1):
            active = [s for s in scenarios if any(j["scenario"] == s and j["rep"] == rep for j in rows)]
            rot = (rep - 1) % len(active) if active else 0
            order = active[rot:] + active[:rot]
            for ci, scenario in enumerate(order):
                row = next(j for j in rows if j["scenario"] == scenario and j["rep"] == rep)
                vs = list(row["variants"])
                shift = (rep - 1 + ci) % len(vs)
                for v in vs[shift:] + vs[:shift]:
                    jobs.append((group, scenario, v, rep))
    total = len(jobs)
    for index, (group, scenario, variant, rep) in enumerate(jobs):
        job = out / "online" / scenario / variant / f"timing-r{rep}"
        if job.exists() and (job / "result.json").exists():
            if not args.resume:
                shutil.rmtree(job)
            else:
                print(f"[{index + 1}/{total}] {scenario}/{variant}/r{rep} ... skip (resume)", flush=True)
                parse_frames(job, keep_db=rep == 1 and scenario in KEEP_DB_CASES)
                continue
        job.mkdir(parents=True, exist_ok=True)
        spec = base_spec(scenario, variant, rep)
        run_env = dict(env)
        run_env["QV2_PERF_JOB"] = str(job)
        run_env["QV2_PERF_SPEC"] = json.dumps(spec, separators=(",", ":"))
        print(f"[{index + 1}/{total}] {group} {scenario}/{variant}/r{rep} ...", flush=True)
        with (job / "run.log").open("wb") as log:
            proc = subprocess.run(
                [str(exe), "-test.run=^TestZstdValidateProbe$", "-test.v", "-test.timeout=60m"],
                cwd=ENGINE, env=run_env, stdout=log, stderr=subprocess.STDOUT,
            )
        if proc.returncode != 0:
            print((job / "run.log").read_text(encoding="utf-8", errors="replace")[-4000:], file=sys.stderr)
            raise SystemExit(f"probe failed: {job}")
        result = json.loads((job / "result.json").read_text(encoding="utf-8"))
        if result.get("check_errors"):
            print("VERIFICATION ERRORS:", result["check_errors"][:5], file=sys.stderr)
            raise SystemExit(f"verification failed: {job}")
        keep = rep == 1 and scenario in KEEP_DB_CASES
        print(
            "  wall={:.3f}s feed={:.3f}s flush={:.3f}s cpu={:.3f}s merges={} partMB={:.2f} mergeMB={:.2f} def={} fast={} skip={} hi={} checks={} errs={}".format(
                result["total_ns"] / 1e9, result["feed_ns"] / 1e9, result["flush_ns"] / 1e9,
                (result["proc_user_ns"] + result["proc_kernel_ns"]) / 1e9,
                result["stats"]["merges"], result["stats"]["part_bytes"] / 1e6, result["stats"]["merge_bytes"] / 1e6,
                result["default_frames"], result["fast_frames"], result.get("skipped_frames", 0),
                result.get("high_saving_frames", 0), result["checks"], len(result.get("check_errors", [])),
            ), flush=True,
        )
        parse_frames(job, keep_db=keep)
    print("write suite done:", out, flush=True)


def read_scenarios(out: Path) -> list[dict]:
    old = OLD_RUN / "online"
    new = out / "online"
    specs = [
        {"name": "high-noise-old", "kind": "synthetic", "field_path": "", "partition_interval_ns": 0,
         "dbs": [{"name": "d16", "dir": str(old / "high-noise/d16/timing-r1/db")},
                 {"name": "d8", "dir": str(old / "high-noise/d8/timing-r1/db")}],
         "reps": 100, "warmup": 10},
        {"name": "field-old", "kind": "field", "field_path": str(FIELD_PATH), "partition_interval_ns": 31 * DAY_NS,
         "dbs": [{"name": "d16", "dir": str(old / "field/d16/timing-r1/db")},
                 {"name": "d8", "dir": str(old / "field/d8/timing-r1/db")}],
         "reps": 50, "warmup": 5},
        {"name": "high-noise-nomerge-skip", "kind": "synthetic", "field_path": "", "partition_interval_ns": 0,
         "dbs": [{"name": v, "dir": str(new / "high-noise-nomerge" / v / "timing-r1/db")}
                 for v in ("d16", "d8", "d8-skip4", "d8-skip16")],
         "reps": 50, "warmup": 5},
        {"name": "field-skip", "kind": "field", "field_path": str(FIELD_PATH), "partition_interval_ns": 31 * DAY_NS,
         "dbs": [{"name": v, "dir": str(new / "field" / v / "timing-r1/db")}
                 for v in ("d16", "d8", "d8-skip4", "d8-skip16")],
         "reps": 50, "warmup": 5},
    ]
    return specs


def run_read(args, out: Path, exe: Path, env: dict) -> None:
    for spec in read_scenarios(out):
        if args.cases and spec["name"] not in args.cases:
            continue
        missing = [d["dir"] for d in spec["dbs"] if not Path(d["dir"]).exists()]
        if missing:
            print(f"skip read scenario {spec['name']}: missing DBs {missing[:2]}", file=sys.stderr)
            continue
        job = out / "read" / spec["name"]
        if job.exists() and (job / "result.json").exists() and args.resume:
            print(f"read {spec['name']} ... skip (resume)", flush=True)
            continue
        if job.exists():
            shutil.rmtree(job)
        job.mkdir(parents=True, exist_ok=True)
        (job / "spec.json").write_text(json.dumps(spec, indent=2) + "\n", encoding="utf-8")
        run_env = dict(env)
        run_env["QV2_READ_JOB"] = str(job)
        run_env["QV2_READ_SPEC"] = json.dumps(spec, separators=(",", ":"))
        print(f"read {spec['name']} (reps={spec['reps']}, dbs={[d['name'] for d in spec['dbs']]}) ...", flush=True)
        with (job / "run.log").open("wb") as log:
            proc = subprocess.run(
                [str(exe), "-test.run=^TestZstdValidateRead$", "-test.v", "-test.timeout=60m"],
                cwd=ENGINE, env=run_env, stdout=log, stderr=subprocess.STDOUT,
            )
        if proc.returncode != 0:
            print((job / "run.log").read_text(encoding="utf-8", errors="replace")[-4000:], file=sys.stderr)
            raise SystemExit(f"read probe failed: {job}")
        result = json.loads((job / "result.json").read_text(encoding="utf-8"))
        for name, r in result["dbs"].items():
            print("  {} wall_med={:.2f}ms p95={:.2f}ms cpu_med={:.2f}ms mismatch_total={}".format(
                name, r["wall_ms"]["median_ms"], r["wall_ms"]["p95_ms"], r["cpu_ms"]["median_ms"], result["mismatch_total"]), flush=True)
        if not result.get("consistency_ok"):
            raise SystemExit(f"read consistency failed: {job}")
    print("read suite done:", out, flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", nargs="?", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--suite", choices=("write", "read"), default="write")
    parser.add_argument("--group", choices=("boundary", "skip", "extra", "all"), default="all")
    parser.add_argument("--cases", nargs="*", default=None)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--no-build", action="store_true")
    args = parser.parse_args()

    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.update(GOMAXPROCS="4", GOGC="100", GOMEMLIMIT="off", GOWORK="off")

    overlay_pw = out / "overlay" / "part_writer.go"
    make_part_writer_overlay(ENGINE / "part_writer.go", overlay_pw)
    overlay = out / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(ENGINE / "perf_probe_test.go"): str(HERE / "validate_probe_test.go.in"),
        str(ENGINE / "read_probe_test.go"): str(HERE / "validate_read_test.go.in"),
        str(ENGINE / "part_writer.go"): str(overlay_pw),
    }}, indent=2) + "\n", encoding="utf-8")
    exe = out / "validate.test.exe"
    build(exe, overlay, out, env, force=not args.no_build)
    if args.suite == "write":
        run_write(args, out, exe, env)
    else:
        run_read(args, out, exe, env)


if __name__ == "__main__":
    main()
