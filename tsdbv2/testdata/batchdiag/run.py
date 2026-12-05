"""Replay the V1/V2 write and query matrix from a checkout of qv-lite."""
import argparse
import contextlib
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
BATCHES = (1, 16, 128, 256, 512, 2048, 8192, 65536, 0)
SUITES = {
    "capacity": (("dense", "steady", "cluster", "cardinality", "late", "dup", "noise"), BATCHES),
    "writers4": (("cluster", "dense"), BATCHES),
    "mixed": (("steady", "cardinality"), BATCHES),
    "edge": (("dense", "steady", "cardinality"), (2047, 2049, 100000)),
    "wind": (("wind",), BATCHES),
}

def add_counter(overlays, build_dir, source, anchor, addition, count):
    path = ROOT / source
    code = path.read_text(encoding="utf-8")
    if code.count(anchor) != count:
        raise RuntimeError(f"WAL probe no longer matches {source}")
    temp = build_dir / (path.parent.name + "-" + path.name)
    temp.write_text(code.replace(anchor, addition), encoding="utf-8")
    overlays[str(path)] = str(temp)

def build(build_dir, env):
    # These files exist only in the Go tool's build view. V1's normal flusher
    # handles the final WAL so both archived sizes cover every submitted row.
    overlays = {
        str(ROOT / "tsdb/bench_matrix_probe.go"): str(HERE / "v1_probe.go.in"),
        str(ROOT / "tsdbv2/bench_matrix_probe.go"): str(HERE / "v2_probe.go.in"),
    }
    write_v1 = "if _, err := ws.writeBuffer.Write(batchBuf); err != nil {"
    add_counter(overlays, build_dir, "tsdb/wal_write.go", write_v1,
                "diagV1WalBytes.Add(uint64(len(batchBuf))); diagV1Calls.Add(1)\n" + write_v1, 2)
    write_v2 = "n, err := w.f.Write(frames)"
    add_counter(overlays, build_dir, "tsdbv2/wal.go", write_v2,
                write_v2 + "\n diagWalB.Add(uint64(n)); diagWalCalls.Add(1)", 1)
    overlay = build_dir / "overlay.json"
    overlay.write_text(json.dumps({"Replace": overlays}), encoding="utf-8")
    executable = build_dir / ("batchdiag.exe" if os.name == "nt" else "batchdiag")
    subprocess.run(["go", "build", "-overlay", str(overlay), "-o", str(executable),
                    "./tsdbv2/testdata/batchdiag"], cwd=ROOT, env=env, check=True)
    return executable

def trial(executable, engine, shape, suite, width, env):
    mode = "capacity" if suite in ("wind", "edge", "smoke") else suite
    with tempfile.TemporaryDirectory(prefix="qv-batch-") as data:
        proc = subprocess.run([str(executable), engine, shape, mode, data, str(width)],
                              cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
    if proc.returncode:
        raise RuntimeError(proc.stdout + proc.stderr)
    return json.loads(proc.stdout.strip().splitlines()[-1])

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", action="append", choices=SUITES, help="repeat to run multiple suites")
    parser.add_argument("--shape", action="append", help="limit suites to these shapes")
    parser.add_argument("--batch", action="append", type=int, help="limit to these batch sizes; 0 alternates sizes")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--wind-csv", type=Path, help="41001h2023.csv from the historical wind test")
    parser.add_argument("--wind-partition-days", type=int, default=31, help="V2 partition span in the wind test (default 31 days)")
    parser.add_argument("--wind-commit-timing", action="store_true", help="time V2 encoding, archive append/open, and publication during the wind flush")
    parser.add_argument("--out", type=Path, help="new JSONL file; defaults to stdout")
    parser.add_argument("--smoke", action="store_true", help="one small workload and two batch sizes")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    if not 1 <= args.wind_partition_days <= 106751:
        parser.error("--wind-partition-days must fit in a positive Go duration")
    env = dict(os.environ, GOMAXPROCS="4")
    suites = args.suite or ["capacity", "writers4", "mixed", "edge"]
    cases = {name: list(itertools.product(*SUITES[name])) for name in suites}
    if "wind" in suites:
        if not args.wind_csv or not args.wind_csv.is_file():
            parser.error("--suite wind needs --wind-csv")
        env["QV_WIND_CSV"] = str(args.wind_csv.resolve())
        env["QV_BENCH_WIND_PARTITION"] = f"{args.wind_partition_days * 24}h"
        env["QV_BENCH_WIND_COMMIT_TIMING"] = "1" if args.wind_commit_timing else "0"
    if args.smoke:
        cases = {"smoke": [("smoke", 1), ("smoke", 2048)]}
        args.rounds = 1
    for name, grid in cases.items():
        cases[name] = [(s, w) for s, w in grid if (not args.shape or s in args.shape)
                       and (not args.batch or w in args.batch)]
    if not any(cases.values()):
        parser.error("no cases selected")
    output = args.out.open("x", encoding="utf-8") if args.out else contextlib.nullcontext(sys.stdout)
    mismatches = 0
    with output as stream, tempfile.TemporaryDirectory(prefix="qv-batch-build-") as tmp:
        exe = build(Path(tmp), env)
        for name, grid in cases.items():
            for t in range(args.rounds):
                plan = grid[t*5:] + grid[:t*5]
                for j, (shape, batch) in enumerate(plan):
                    engines = ("v1", "v2") if (j+t) % 2 == 0 else ("v2", "v1")
                    for engine in engines:
                        row = trial(exe, engine, shape, name, batch, env)
                        row.update(Round=t+1, Suite=name)
                        if shape == "wind":
                            row["WindCommitTimingEnabled"] = args.wind_commit_timing
                            if engine == "v2":
                                row["WindPartitionDays"] = args.wind_partition_days
                        print(json.dumps(row, separators=(",", ":")), file=stream, flush=True)
                        if row["Error"]:
                            mismatches += 1
                            print(f"{engine} {shape} {batch}: {row['Error']}", file=sys.stderr)
                print(f"{name} round {t+1} complete", file=sys.stderr)
    if mismatches:
        print(f"{mismatches} completed trials differed from the expected time/value model.", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
