#!/usr/bin/env python3
"""Run the zstd fastFrame threshold probe through go test -overlay (no production edits).

Variants inject researchFastSaveDenom (16/8/4) and optionally force the first
frame of each part to the fast encoder (d8-first). Timing passes are serial
processes, interleaved across variants and cases; each run's DB is parsed by
frames.py and kept only for timing-r1 (all result.json/frames.json are kept).
"""

from __future__ import annotations

import argparse
import fnmatch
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
DEFAULT_OUT = REPO / "bin/audit/v2-zstd-policy-20261222"
FIELD_PATH = REPO / "bin/audit/write-pprof-20m-139d581/field-20m.bin"
DEFAULT_POINTS = 20_000_000
DAY_NS = 24 * 3600 * 1_000_000_000

VARIANTS = [("d16", 16, False), ("d8", 8, False), ("d4", 4, False)]
FIRST_FAST_CASES = {"high-noise", "high-noise-nomerge"}
PROFILE_PLAN = {
    "high-noise-nomerge": ["d16", "d8", "d4"],
    "high-noise": ["d16", "d8", "d4"],
    "high-dec2": ["d16", "d8"],
    "field": ["d16", "d8"],
}

CASES = [
    {"name": "high-noise", "shape": "high", "value": "noise", "precision": 0,
     "disable_merge": False, "maxparts": 32},
    {"name": "high-noise-nomerge", "shape": "high", "value": "noise", "precision": 0,
     "disable_merge": True, "maxparts": 32},
    {"name": "high-dec2", "shape": "high", "value": "dec2", "precision": 2,
     "disable_merge": False, "maxparts": 32},
    {"name": "dense-dec2", "shape": "dense", "value": "dec2", "precision": 2,
     "disable_merge": False, "maxparts": 32},
    {"name": "field", "shape": "field", "value": "field", "precision": 0,
     "disable_merge": False, "maxparts": 32, "partition_interval_ns": 31 * DAY_NS},
]


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_part_writer_overlay(src: Path, dest: Path) -> None:
    """Generate the overlay part_writer.go from current production source.

    Only the threshold expression is parameterised (researchFastSaveDenom,
    default 16 -> identical to production), instrumentation counters are added
    in writeFrame, and researchFastFirstFrame optionally forces frame 0 fast.
    Nothing else changes.
    """
    text = src.read_text(encoding="utf-8")
    original = text

    def rep(old: str, new: str) -> None:
        nonlocal text
        if text.count(old) != 1:
            raise SystemExit(f"part_writer overlay anchor not found exactly once:\n{old}")
        text = text.replace(old, new, 1)

    rep('\t"fmt"\n\n\t"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"',
        '\t"fmt"\n\t"sync/atomic"\n\n\t"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"')
    rep('// partWriter 暂存单个待提交数据区（QVP2）',
        '// 研究 overlay 注入的阈值变量与帧计数（默认值与生产行为一致）。\n'
        'var (\n'
        '\tresearchFastSaveDenom  = 16\n'
        '\tresearchFastFirstFrame = false\n'
        '\tresearchDefaultFrames  atomic.Uint64\n'
        '\tresearchFastFrames     atomic.Uint64\n'
        ')\n\n'
        '// partWriter 暂存单个待提交数据区（QVP2）')
    rep('\tpw.frames++ // 目录项按提交顺序编号，即便启用了并发压缩池也严格保序\n'
        '\tif pw.pool != nil {\n'
        '\t\tpw.raw = pw.pool.submit(pw, pw.raw)\n'
        '\t\treturn\n'
        '\t}\n'
        '\tpw.comp = pw.store.compress(pw.raw, pw.comp[:0], pw.fastFrame)\n',
        '\tfirst := pw.frames == 0\n'
        '\tif first && researchFastFirstFrame {\n'
        '\t\tpw.fastFrame = true\n'
        '\t}\n'
        '\tpw.frames++ // 目录项按提交顺序编号，即便启用了并发压缩池也严格保序\n'
        '\tif pw.pool != nil {\n'
        '\t\tpw.raw = pw.pool.submit(pw, pw.raw)\n'
        '\t\treturn\n'
        '\t}\n'
        '\tpw.comp = pw.store.compress(pw.raw, pw.comp[:0], pw.fastFrame)\n')
    rep('\t// 相邻行组通常数值分布接近，但仍逐帧尝试压缩，一旦序列切换立刻能省空间。\n'
        '\tpw.fastFrame = len(raw) >= 4<<10 && len(raw)-len(comp) < len(raw)/16\n',
        '\t// 相邻行组通常数值分布接近，但仍逐帧尝试压缩，一旦序列切换立刻能省空间。\n'
        '\tif pw.fastFrame {\n'
        '\t\tresearchFastFrames.Add(1)\n'
        '\t} else {\n'
        '\t\tresearchDefaultFrames.Add(1)\n'
        '\t}\n'
        '\tpw.fastFrame = len(raw) >= 4<<10 && len(raw)-len(comp) < len(raw)/researchFastSaveDenom\n')
    # safety: ensure only the intended edits differ from current production source
    if text == original:
        raise SystemExit("part_writer overlay generation made no change")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(text, encoding="utf-8")


def variants_for(case_name: str) -> list[tuple[str, int, bool]]:
    out = list(VARIANTS)
    if case_name in FIRST_FAST_CASES:
        out.append(("d8-first", 8, True))
    return out


def base_spec(case: dict, points: int) -> dict:
    spec = {
        "name": case["name"],
        "variant": "",
        "pass": "",
        "mode": "online",
        "shape": case["shape"],
        "value": case["value"],
        "points": points,
        "precision": case["precision"],
        "workers": 0,
        "fast_denom": 16,
        "first_fast": False,
        "partition_interval_ns": case.get("partition_interval_ns", 0),
        "nocompress": False,
        "disable_merge": case["disable_merge"],
        "handles": False,
        "maxparts": case["maxparts"],
        "memtable_bytes": 32 << 20,
        "batch": 512,
        "profile": False,
        "sync": "synced",
        "field_path": str(FIELD_PATH) if case["shape"] == "field" else "",
    }
    return spec


def run_cmd(cmd: list[str], cwd: Path, env: dict | None = None) -> subprocess.CompletedProcess:
    proc = subprocess.run(cmd, cwd=cwd, env=env, text=True, capture_output=True)
    return proc


def pprof_report(exe: Path, job: Path, name: str, label: str, *flags: str) -> None:
    src = job / f"{name}.pprof"
    if not src.exists():
        return
    cmd = ["go", "tool", "pprof", *flags, str(exe), str(src)]
    with (job / f"{label}.txt").open("wb") as f:
        proc = subprocess.run(cmd, cwd=REPO, stdout=f, stderr=subprocess.STDOUT)
    if proc.returncode != 0:
        print(f"warning: pprof {name} failed in {job}", file=sys.stderr)


def parse_frames(job: Path, keep_db: bool, force: bool = False) -> None:
    frames_path = job / "frames.json"
    if frames_path.exists() and not force:
        return
    db = job / "db"
    if not db.exists():
        print(f"warning: no db to parse in {job}", file=sys.stderr)
        return
    sys.path.insert(0, str(HERE))
    from frames import analyze_db

    frames = analyze_db(db)
    frames_path.write_text(json.dumps(frames, indent=2) + "\n", encoding="utf-8")
    if not keep_db:
        shutil.rmtree(db, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", nargs="?", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--points", type=int, default=DEFAULT_POINTS)
    parser.add_argument("--reps", type=int, default=5, help="timing passes per case/variant")
    parser.add_argument("--cases", nargs="*", default=None, help="glob filter on case name")
    parser.add_argument("--variants", nargs="*", default=None, help="variant names (e.g. d16 d8)")
    parser.add_argument("--skip-profile", action="store_true")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--keep-db", action="store_true", help="keep DB for every timing run, not just r1")
    parser.add_argument("--only-profile", action="store_true", help="skip timing jobs")
    args = parser.parse_args()

    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if not FIELD_PATH.exists() and any(c["shape"] == "field" for c in CASES):
        print(f"warning: field input missing: {FIELD_PATH}", file=sys.stderr)

    env = dict(os.environ)
    env.update(GOMAXPROCS="4", GOGC="100", GOMEMLIMIT="off", GOWORK="off")

    overlay_pw = out / "overlay" / "part_writer.go"
    make_part_writer_overlay(ENGINE / "part_writer.go", overlay_pw)
    overlay = out / "overlay.json"
    overlay.write_text(
        json.dumps({
            "Replace": {
                str(ENGINE / "perf_probe_test.go"): str(HERE / "probe_test.go.in"),
                str(ENGINE / "part_writer.go"): str(overlay_pw),
            }
        }, indent=2) + "\n",
        encoding="utf-8",
    )
    exe = out / "zstd-policy.test.exe"
    if not args.no_build or not exe.exists():
        print("building probe binary ...", flush=True)
        proc = subprocess.run(
            ["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
             "-c", "-o", str(exe), "./tsdbv2/internal/engine"],
            cwd=REPO, env=env, text=True, capture_output=True,
        )
        if proc.returncode != 0:
            print(proc.stdout[-4000:], file=sys.stderr)
            print(proc.stderr[-4000:], file=sys.stderr)
            raise SystemExit("build failed")
        meta = {
            "baseline": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=REPO).strip(),
            "go": subprocess.check_output(["go", "version"], text=True, cwd=REPO).strip(),
            "platform": platform.platform(),
            "gomaxprocs": 4, "gogc": 100, "gomemlimit": "off",
            "points": args.points,
            "reps": args.reps,
            "variants": [list(v) for v in VARIANTS] + [["d8-first", 8, True]],
            "cases": [c["name"] for c in CASES],
            "part_writer_source_sha256": sha256(ENGINE / "part_writer.go"),
            "probe_source_sha256": sha256(HERE / "probe_test.go.in"),
            "overlay_part_writer_sha256": sha256(overlay_pw),
        }
        field_meta = out / "field-input.json"
        if field_meta.exists():
            meta["field_input"] = json.loads(field_meta.read_text(encoding="utf-8"))
        (out / "build.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")

    cases = [c for c in CASES if c["name"] != "field" or FIELD_PATH.exists()]
    if args.cases:
        cases = [c for c in cases if any(fnmatch.fnmatchcase(c["name"], p) for p in args.cases)]
    if args.variants:
        wanted = set(args.variants)
    else:
        wanted = None

    def keep_variant(case_name: str) -> list[tuple[str, int, bool]]:
        vs = variants_for(case_name)
        return [v for v in vs if wanted is None or v[0] in wanted]

    jobs: list[dict] = []
    if not args.only_profile:
        reps = max(1, args.reps)
        for rep in range(1, reps + 1):
            case_order = cases[rep - 1:] + cases[:rep - 1]
            for ci, case in enumerate(case_order):
                vs = keep_variant(case["name"])
                if not vs:
                    continue
                shift = (rep - 1 + ci) % len(vs)
                for name, denom, first in vs[shift:] + vs[:shift]:
                    spec = base_spec(case, args.points)
                    spec.update(variant=name, **{"pass": f"timing-r{rep}"})
                    spec["fast_denom"] = denom
                    spec["first_fast"] = first
                    spec["profile"] = False
                    job = out / "online" / case["name"] / name / f"timing-r{rep}"
                    jobs.append({"job": job, "spec": spec, "keep_db": args.keep_db or rep == 1, "profile": False})
    if not args.skip_profile:
        for case_name, variant_names in PROFILE_PLAN.items():
            if not any(c["name"] == case_name for c in cases):
                continue
            if args.cases and not any(fnmatch.fnmatchcase(case_name, p) for p in args.cases):
                continue
            case = next(c for c in CASES if c["name"] == case_name)
            for variant_name in variant_names:
                if wanted is not None and variant_name not in wanted:
                    continue
                denom, first = next((d, f) for n, d, f in variants_for(case_name) if n == variant_name)
                spec = base_spec(case, args.points)
                spec.update(variant=variant_name, **{"pass": "profile"})
                spec["fast_denom"] = denom
                spec["first_fast"] = first
                spec["profile"] = True
                job = out / "online" / case_name / variant_name / "profile"
                jobs.append({"job": job, "spec": spec, "keep_db": False, "profile": True})

    for index, item in enumerate(jobs):
        job, spec = item["job"], item["spec"]
        if args.resume and (job / "result.json").exists():
            print(f"[{index + 1}/{len(jobs)}] {spec['name']} {spec['variant']} {spec['pass']} ... skip (resume)", flush=True)
            parse_frames(job, keep_db=item["keep_db"])
            continue
        if job.exists():
            shutil.rmtree(job)
        job.mkdir(parents=True, exist_ok=True)
        run_env = dict(env)
        run_env["QV2_PERF_JOB"] = str(job)
        run_env["QV2_PERF_SPEC"] = json.dumps(spec, separators=(",", ":"))
        print(f"[{index + 1}/{len(jobs)}] {spec['name']} {spec['variant']} {spec['pass']} ...", flush=True)
        with (job / "run.log").open("wb") as log:
            proc = subprocess.run(
                [str(exe), "-test.run=^TestZstdPolicyProbe$", "-test.v", "-test.timeout=30m"],
                cwd=ENGINE, env=run_env, stdout=log, stderr=subprocess.STDOUT,
            )
        if proc.returncode != 0:
            print((job / "run.log").read_text(encoding="utf-8", errors="replace")[-4000:], file=sys.stderr)
            raise SystemExit(f"probe failed: {job}")
        result = json.loads((job / "result.json").read_text(encoding="utf-8"))
        if result.get("check_errors"):
            print("VERIFICATION ERRORS:", result["check_errors"][:10], file=sys.stderr)
            raise SystemExit(f"verification failed: {job}")
        print(
            "  wall={:.3f}s feed={:.3f}s flush={:.3f}s settle={:.3f}s merges={} cpu={:.3f}s partMB={:.2f} mergeMB={:.2f} def={} fast={} checks={} api={} errs={}".format(
                result["total_ns"] / 1e9, result["feed_ns"] / 1e9, result["flush_ns"] / 1e9,
                result["settle_ns"] / 1e9, result["stats"]["merges"],
                (result["proc_user_ns"] + result["proc_kernel_ns"]) / 1e9,
                result["stats"]["part_bytes"] / 1e6, result["stats"]["merge_bytes"] / 1e6,
                result["default_frames"], result["fast_frames"],
                result["checks"], result["api_checks"], len(result.get("check_errors", [])),
            ),
            flush=True,
        )
        parse_frames(job, keep_db=item["keep_db"])
        if item["profile"]:
            pprof_report(exe, job, "cpu", "cpu-cum-all", "-top", "-cum", "-nodecount=700", "-unit=ms")
            pprof_report(exe, job, "cpu", "cpu-flat", "-top", "-nodecount=50", "-unit=ms")
            pprof_report(exe, job, "cpu", "zstd-cum", "-top", "-cum", "-nodecount=120", "-unit=ms", "-focus=zstd")
            pprof_report(exe, job, "cpu", "flush-cum", "-top", "-cum", "-nodecount=120", "-unit=ms", "-focus=flushLoop")
            pprof_report(exe, job, "cpu", "merge-cum", "-top", "-cum", "-nodecount=120", "-unit=ms", "-focus=mergeLoop")
            pprof_report(exe, job, "allocs", "allocs-top", "-top", "-nodecount=30", "-sample_index=alloc_space", "-unit=KB")
            pprof_report(exe, job, "block", "block-top", "-top", "-nodecount=25", "-unit=ms")
    print("done:", out, flush=True)


if __name__ == "__main__":
    main()
