#!/usr/bin/env python3
"""Run the current-HEAD V2 write/compression probe and keep profiles + raw results."""

from __future__ import annotations

import argparse
import fnmatch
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
DEFAULT_OUT = REPO / "bin/audit/v2-write-current-20261222"
DEFAULT_ONLINE_POINTS = 20_000_000
DEFAULT_FLUSH_POINTS = 10_000_000


def common_spec(points: int, shape: str, value: str, precision: int) -> dict:
    return {
        "mode": "online",
        "shape": shape,
        "value": value,
        "points": points,
        "precision": precision,
        "workers": 0,
        "nocompress": False,
        "disable_merge": False,
        "handles": False,
        "maxparts": 32,
        "memtable_bytes": 32 << 20,
        "batch": 512,
        "profile": False,
        "sync": "synced",
    }


def online_specs(points: int) -> list[dict]:
    cases = [
        ("dense-dec2", "dense", "dec2", 2, 32),
        ("high-dec2", "high", "dec2", 2, 32),
        ("high-dec2-nomerge", "high", "dec2", 2, 1_000_000),
        ("high-raw", "high", "raw", 0, 32),
        ("high-raw-nomerge", "high", "raw", 0, 1_000_000),
        ("high-noise", "high", "noise", 0, 32),
        ("high-noise-nomerge", "high", "noise", 0, 1_000_000),
        ("high-noise-plain", "high", "noise", 0, 32),
        ("high-noise-plain-nomerge", "high", "noise", 0, 1_000_000),
        ("high-dec2-handles", "high", "dec2", 2, 32),
    ]
    out = []
    for name, shape, value, precision, maxparts in cases:
        spec = common_spec(points, shape, value, precision)
        spec.update(
            name=name,
            maxparts=maxparts,
            disable_merge=name.endswith("-nomerge"),
            nocompress="-plain" in name,
        )
        if name.endswith("-handles"):
            spec["handles"] = True
        out.append(spec)
    return out


def flush_specs(points: int, reps: int) -> list[dict]:
    shapes = [
        ("dense-dec2", "dense", "dec2", 2),
        ("high-dec2", "high", "dec2", 2),
        ("high-raw", "high", "raw", 0),
        ("high-noise", "high", "noise", 0),
    ]
    variants = []
    for rep in range(1, reps + 1):
        variants.append((f"w0-timing-r{rep}", 0, False, False))
    variants.append(("w0-profile", 0, False, True))
    for rep in range(1, reps + 1):
        variants.append((f"w4-timing-r{rep}", 4, False, False))
    for rep in range(1, reps + 1):
        variants.append((f"plain-timing-r{rep}", 0, True, False))
    out = []
    for name, shape, value, precision in shapes:
        for variant, workers, nocompress, profile in variants:
            spec = common_spec(points, shape, value, precision)
            spec["pass"] = variant
            spec.update(
                name=name,
                mode="flush",
                workers=workers,
                nocompress=nocompress,
                profile=profile,
                maxparts=1_000_000,
                memtable_bytes=1 << 30,
            )
            out.append(spec)
    return out


def run_cmd(cmd: list[str], cwd: Path, env: dict | None = None) -> None:
    subprocess.run(cmd, cwd=cwd, env=env, check=True)


def pprof_report(exe: Path, job: Path, name: str, label: str, *flags: str) -> None:
    src = job / f"{name}.pprof"
    if not src.exists():
        return
    cmd = ["go", "tool", "pprof", *flags, str(exe), str(src)]
    with (job / f"{label}.txt").open("wb") as f:
        proc = subprocess.run(cmd, cwd=REPO, stdout=f, stderr=subprocess.STDOUT)
    if proc.returncode != 0:
        print(f"warning: pprof {name} failed in {job}", file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", nargs="?", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--suite", choices=("online", "flush", "all"), default="all")
    parser.add_argument("--cases", nargs="*", default=None, help="glob filter on case name")
    parser.add_argument("--points", type=int, default=DEFAULT_ONLINE_POINTS)
    parser.add_argument("--flush-points", type=int, default=DEFAULT_FLUSH_POINTS)
    parser.add_argument("--online-reps", type=int, default=2, help="clean timing passes per online case")
    parser.add_argument("--flush-reps", type=int, default=2, help="clean timing passes per flush variant")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--skip-profile", action="store_true")
    parser.add_argument("--keep", action="store_true", help="keep previous job directories instead of replacing them")
    parser.add_argument("--keep-db", action="store_true", help="keep each job's database files after measurement")
    parser.add_argument("--resume", action="store_true", help="skip jobs that already have result.json")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)

    env = dict(os.environ)
    env.update(GOMAXPROCS="4", GOGC="100", GOMEMLIMIT="off", GOWORK="off")
    overlay = out / "overlay.json"
    overlay.write_text(
        json.dumps({"Replace": {str(ENGINE / "perf_probe_test.go"): str(HERE / "probe_test.go.in")}}),
        encoding="utf-8",
    )
    exe = out / "write-current.test.exe"
    if not args.no_build or not exe.exists():
        print("building probe binary ...", flush=True)
        run_cmd(
            [
                "go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
                "-c", "-o", str(exe), "./tsdbv2/internal/engine",
            ],
            cwd=REPO,
            env=env,
        )
        meta = {
            "baseline": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=REPO).strip(),
            "go": subprocess.check_output(["go", "version"], text=True, cwd=REPO).strip(),
            "platform": platform.platform(),
            "gomaxprocs": 4,
            "gogc": 100,
            "gomemlimit": "off",
            "online_points": args.points,
            "flush_points": args.flush_points,
        }
        (out / "build.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")

    jobs: list[dict] = []
    if args.suite in ("online", "all"):
        specs = online_specs(args.points)
        if args.cases:
            specs = [s for s in specs if any(fnmatch.fnmatchcase(s["name"], c) for c in args.cases)]
        reps = max(1, args.online_reps)
        # Timing rounds are interleaved across cases, with the starting case rotated
        # each round, so a transient desktop burst cannot land on one configuration
        # every time. Profile passes run afterwards.
        timing: dict[tuple[str, int], dict] = {}
        profiles: dict[str, dict] = {}
        for base in specs:
            for rep in range(1, reps + 1):
                spec = dict(base)
                spec["pass"] = f"timing-r{rep}"
                spec["profile"] = False
                timing[(spec["name"], rep)] = spec
            if not args.skip_profile:
                spec = dict(base)
                spec["pass"] = "profile"
                spec["profile"] = True
                profiles[spec["name"]] = spec
        for rep in range(1, reps + 1):
            for offset in range(len(specs)):
                spec = timing[(specs[(offset + rep - 1) % len(specs)]["name"], rep)]
                jobs.append({"job": out / "online" / spec["name"] / spec["pass"], "spec": spec})
        for offset in range(len(specs)):
            spec = profiles.get(specs[(offset + 1) % len(specs)]["name"])
            if spec:
                jobs.append({"job": out / "online" / spec["name"] / spec["pass"], "spec": spec})
    if args.suite in ("flush", "all"):
        reps = max(1, args.flush_reps)
        specs = flush_specs(args.flush_points, reps)
        if args.cases:
            specs = [s for s in specs if any(fnmatch.fnmatchcase(s["name"], c) for c in args.cases)]
        bases = []
        for spec in specs:
            if spec["name"] not in bases:
                bases.append(spec["name"])
        by_pass = {(spec["name"], spec["pass"]): spec for spec in specs}
        for rep in range(1, reps + 1):
            for offset in range(len(bases)):
                name = bases[(offset + rep - 1) % len(bases)]
                for variant in ("w0", "w4", "plain"):
                    spec = by_pass.get((name, f"{variant}-timing-r{rep}"))
                    if spec:
                        jobs.append({"job": out / "flush" / name / spec["pass"], "spec": spec})
        if not args.skip_profile:
            for offset in range(len(bases)):
                name = bases[(offset + 1) % len(bases)]
                spec = by_pass.get((name, "w0-profile"))
                if spec:
                    jobs.append({"job": out / "flush" / name / spec["pass"], "spec": spec})

    for index, item in enumerate(jobs):
        job, spec = item["job"], item["spec"]
        if args.resume and (job / "result.json").exists():
            print(f"[{index + 1}/{len(jobs)}] {spec['mode']} {spec['name']} {spec['pass']} ... skip (resume)", flush=True)
            continue
        if job.exists() and not args.keep:
            shutil.rmtree(job)
        job.mkdir(parents=True, exist_ok=True)
        run_env = dict(env)
        run_env["QV2_PERF_JOB"] = str(job)
        run_env["QV2_PERF_SPEC"] = json.dumps(spec, separators=(",", ":"))
        print(f"[{index + 1}/{len(jobs)}] {spec['mode']} {spec['name']} {spec['pass']} ...", flush=True)
        with (job / "run.log").open("wb") as log:
            proc = subprocess.run(
                [str(exe), "-test.run=^TestWriteCurrentProbe$", "-test.v", "-test.timeout=20m"],
                cwd=ENGINE,
                env=run_env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        if proc.returncode != 0:
            print((job / "run.log").read_text(encoding="utf-8", errors="replace")[-4000:], file=sys.stderr)
            raise SystemExit(f"probe failed: {job}")
        result = json.loads((job / "result.json").read_text(encoding="utf-8"))
        print(
            "  total={:.3f}s feed={:.3f}s flush={:.3f}s settle={:.3f}s merges={} cpu={:.3f}s".format(
                result["total_ns"] / 1e9,
                result["feed_ns"] / 1e9,
                result["flush_ns"] / 1e9,
                result["settle_ns"] / 1e9,
                result["stats"]["merges"],
                (result["proc_user_ns"] + result["proc_kernel_ns"]) / 1e9,
            ),
            flush=True,
        )
        if spec["mode"] == "flush":
            sys.path.insert(0, str(HERE))
            from frames import analyze_db

            frames = analyze_db(job / "db")
            (job / "frames.json").write_text(json.dumps(frames, indent=2) + "\n", encoding="utf-8")
        pprof_report(exe, job, "cpu", "cpu-flat", "-top", "-nodecount=40", "-unit=ms")
        pprof_report(exe, job, "cpu", "cpu-cum", "-top", "-cum", "-nodecount=50", "-unit=ms")
        pprof_report(exe, job, "allocs", "allocs-top", "-top", "-nodecount=30", "-sample_index=alloc_space", "-unit=KB")
        pprof_report(exe, job, "block", "block-top", "-top", "-nodecount=25", "-unit=ms")
        pprof_report(exe, job, "mutex", "mutex-top", "-top", "-nodecount=25", "-unit=ms")
        if not args.keep_db:
            shutil.rmtree(job / "db", ignore_errors=True)

    print("done:", out, flush=True)


if __name__ == "__main__":
    main()
