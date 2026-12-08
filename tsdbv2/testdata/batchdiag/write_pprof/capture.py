"""Capture comparable V2 CPU, allocation and waiting profiles at 20M points."""
import argparse
import csv
from datetime import datetime
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
ENGINE = REPO / "tsdbv2/internal/engine"
DEFAULT_SOURCE = REPO / "bin/audit/v2spike/_field-series-20261207/sources/electricity.csv"
POINTS = 20_000_000
CASES = ("dense", "high", "high-budget", "high-writers", "high-large", "dense-small",
         "dense-late", "shared", "field")
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from field_inputs import BDG_SHA, Panel, sha, timestamp


def prepare_panel(source, out):
    path = out / "field-20m.bin"
    receipt = out / "field-input.json"
    if path.exists() and receipt.exists():
        meta = json.loads(receipt.read_bytes())
        if meta["rows"] == POINTS and sha(path) == meta["panel_sha256"]:
            return path
        raise ValueError("existing field panel does not match its receipt")
    if sha(source) != BDG_SHA:
        raise ValueError("electricity.csv differs from the archived source")
    first = last = None
    with tempfile.TemporaryDirectory(dir=out) as tmp, source.open(encoding="utf-8-sig", newline="") as f:
        with (Path(tmp) / "rows.bin").open("w+b") as body:
            panel = Panel(body)
            rows = csv.reader(f)
            stamp, *tags = next(rows)
            if stamp != "timestamp" or len(set(tags)) != len(tags) or not all(tags):
                raise ValueError("invalid meter columns")
            previous = ""
            for date, *cells in rows:
                if date <= previous or len(cells) != len(tags):
                    raise ValueError(f"invalid hour {date}")
                previous = date
                ts = timestamp(datetime.fromisoformat(date))
                for tag, cell in zip(tags, cells, strict=True):
                    if not cell:
                        continue
                    value = float(cell)
                    if not math.isfinite(value):
                        continue
                    panel.add(tag, ts, value)
                    if first is None:
                        first = date
                    last = date
                    if panel.rows == POINTS:
                        break
                if panel.rows == POINTS:
                    break
            if panel.rows != POINTS:
                raise ValueError(f"source only has {panel.rows} usable points")
            packed = Path(tmp) / "panel.bin"
            meta = panel.save(packed)
            packed.replace(path)
    meta.update(source_sha256=BDG_SHA, first=first, last=last)
    receipt.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    return path


def pprof(exe, job, filename, *flags, profile="cpu"):
    cmd = ["go", "tool", "pprof", *flags, str(exe), str(job / f"{profile}.pprof")]
    report = subprocess.check_output(cmd, cwd=REPO, stderr=subprocess.STDOUT)
    (job / filename).write_bytes(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--cases", choices=(*CASES, "high-no-merge"), nargs="+", default=CASES)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--timing-only", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off", GOMEMLIMIT="off", GOGC="100")
    overlay = out / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(ENGINE / "large_write_http_profile_test.go"): str(HERE / "probe_test.go"),
    }}), encoding="utf-8")
    exe = out / "write-profile.test.exe"
    subprocess.run(["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
                    "-c", "-o", str(exe), "./tsdbv2/internal/engine"], cwd=REPO, env=env, check=True)
    meta = {
        "baseline": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=REPO).strip(),
        "go": subprocess.check_output(["go", "version"], text=True, cwd=REPO).strip(),
        "platform": platform.platform(), "gomaxprocs": 4, "gogc": 100, "gomemlimit": "off",
    }
    (out / "build.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    for case in args.cases:
        job = out / case
        job.mkdir()
        panel = ""
        if case == "field":
            print("preparing BDG field input", flush=True)
            panel = str(prepare_panel(args.source, out))
        print("running", case, flush=True)
        run_env = dict(env, QV_WRITE_PROFILE_JOB=str(job), QV_WRITE_PROFILE_CASE=case,
                       QV_WRITE_PROFILE_PANEL=panel, QV_WRITE_PROFILE_TIMING_ONLY="1" if args.timing_only else "")
        subprocess.run([str(exe), "-test.run=^TestLargeWriteHTTPProfile$", "-test.v", "-test.timeout=10m"],
                       cwd=ENGINE, env=run_env, check=True)
        if not args.timing_only:
            pprof(exe, job, "cpu-flat.txt", "-top", "-nodecount=25", "-unit=ms")
            pprof(exe, job, "cpu-cum.txt", "-top", "-cum", "-nodecount=55", "-unit=ms")
            pprof(exe, job, "cpu-traces.txt", "-traces", "-unit=ms")
            pprof(exe, job, "block-cum.txt", "-top", "-cum", "-nodecount=36", "-unit=ms", profile="block")
            pprof(exe, job, "mutex-cum.txt", "-top", "-cum", "-nodecount=25", "-unit=ms", profile="mutex")
            pprof(exe, job, "alloc-cum.txt", "-top", "-cum", "-nodecount=30", "-sample_index=alloc_space", profile="allocs")


if __name__ == "__main__":
    main()
