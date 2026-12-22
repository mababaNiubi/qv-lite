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
import zipfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
BATCHES = (1, 16, 128, 256, 512, 2048, 8192, 65536, 0)
SUITES = {
    "capacity": (("dense", "steady", "cluster", "cardinality", "late", "dup", "noise"), BATCHES),
    "writers4": (("cluster", "dense"), BATCHES),
    "mixed": (("steady", "cardinality"), BATCHES),
    "edge": (("dense", "steady", "cardinality"), (2047, 2049, 100000)),
    "wind": (("wind",), BATCHES),
    "exact": (("dense", "steady", "cardinality", "noise", "wave", "ieee", "wind"), BATCHES),
    "field": (("field",), BATCHES),
}

def export_revision(ref, folder):
    revision = subprocess.check_output(["git", "rev-parse", "--verify", "--end-of-options", ref + "^{commit}"],
                                       cwd=ROOT, text=True).strip()
    archive = folder / "source.zip"
    subprocess.run(["git", "archive", "--format=zip", "--output", str(archive), revision], cwd=ROOT, check=True)
    source = folder / "source"
    with zipfile.ZipFile(archive) as bundle:
        bundle.extractall(source)
    return source

def add_counter(overlays, build_dir, path, anchor, addition, count):
    code = path.read_text(encoding="utf-8")
    if code.count(anchor) != count:
        raise RuntimeError(f"WAL probe no longer matches {path}")
    temp = build_dir / (path.parent.name + "-" + path.name + ".in")
    temp.write_text(code.replace(anchor, addition), encoding="utf-8")
    overlays[str(path)] = str(temp)

def build(build_dir, env, root=ROOT):
    # These files exist only in the Go tool's build view. V1's normal flusher
    # handles the final WAL so both archived sizes cover every submitted row.
    v2_api = root / "tsdbv2"
    v2_engine = v2_api / "internal/engine"
    moved = v2_engine.is_dir()
    if not moved:
        v2_engine = v2_api
    wal_dir = v2_api / "internal/wal"
    split_wal = wal_dir.is_dir()
    v2_probe = HERE / "v2_probe.go.in"
    if moved:
        source = v2_probe.read_text(encoding="utf-8")
        source = source.replace("package tsdbv2", "package engine", 1).replace("db.frameSeq", "db.write.seq")
        if split_wal:
            source = source.replace('import "sync/atomic"\n\nvar diagWalB, diagWalCalls atomic.Uint64',
                                    'import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"')
            source = source.replace("return diagWalB.Load(), diagWalCalls.Load(), db.write.seq",
                                    "bytes, calls := wal.BenchmarkWriteCounts(); return bytes, calls, db.write.seq")
        v2_probe = build_dir / v2_probe.name
        v2_probe.write_text(source, encoding="utf-8")
    overlays = {
        str(root / "tsdb/bench_matrix_probe.go"): str(HERE / "v1_probe.go.in"),
        str(v2_engine / "bench_matrix_probe.go"): str(v2_probe),
    }
    if moved:
        # The driver uses the public package in both versions. Forward the
        # diagnostic clock only in the overlay; DB's probe method is already
        # accessible through the type alias.
        clock = build_dir / "v2_clock.go.in"
        clock.write_text('package tsdbv2\n'
                         'import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"\n'
                         'func BenchmarkClockNanos() int64 { return engine.BenchmarkClockNanos() }\n',
                         encoding="utf-8")
        overlays[str(v2_api / "bench_clock_probe.go")] = str(clock)
    if split_wal:
        overlays[str(wal_dir / "bench_write_counts.go")] = str(HERE / "wal_counts.go.in")
    if root != ROOT:
        for driver in HERE.glob("*.go"):
            overlays[str(v2_api / "testdata/research/harness" / driver.name)] = str(driver)
    write_v1 = "if _, err := ws.writeBuffer.Write(batchBuf); err != nil {"
    add_counter(overlays, build_dir, root / "tsdb/wal_write.go", write_v1,
                "diagV1WalBytes.Add(uint64(len(batchBuf))); diagV1Calls.Add(1)\n" + write_v1, 2)
    write_v2 = "n, err := w.f.Write(frames)"
    add_counter(overlays, build_dir, (wal_dir if split_wal else v2_engine) / "wal.go", write_v2,
                write_v2 + "\n diagWalB.Add(uint64(n)); diagWalCalls.Add(1)", 1)
    overlay = build_dir / "overlay.json"
    overlay.write_text(json.dumps({"Replace": overlays}), encoding="utf-8")
    executable = build_dir / ("research-harness.exe" if os.name == "nt" else "research-harness")
    subprocess.run(["go", "build", "-overlay", str(overlay), "-o", str(executable),
                    "./tsdbv2/testdata/research/harness"], cwd=root, env=env, check=True)
    return executable

def trial(executable, engine, shape, suite, width, env):
    mode = "capacity" if suite in ("wind", "edge", "exact", "field", "smoke") else suite
    env = dict(env, QV_BENCH_EXACT="1" if suite in ("exact", "field") else "0")
    with tempfile.TemporaryDirectory(prefix="qv-batch-") as data:
        proc = subprocess.run([str(executable), engine, shape, mode, data, str(width)],
                              cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
    if proc.returncode:
        raise RuntimeError(proc.stdout + proc.stderr)
    return json.loads(proc.stdout.strip().splitlines()[-1])

def round_cases(grid, versions, round_index):
    offset = round_index * 41 % len(grid)
    for j in range(len(grid)):
        index = (offset + j) % len(grid)
        # Use the case's fixed position so rotating the grid cannot cancel
        # the version rotation for a particular workload and batch size.
        shift = (index + round_index) % len(versions)
        yield grid[index], versions[shift:] + versions[:shift]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", action="append", choices=SUITES, help="repeat to run multiple suites")
    parser.add_argument("--engine", choices=("v1", "v2"), help="run only the selected engine")
    parser.add_argument("--shape", action="append", help="limit suites to these shapes")
    parser.add_argument("--batch", action="append", type=int, help="limit to these batch sizes; 0 alternates sizes")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--compare-ref", help="alternate baseline V2, checkout V2, and baseline V1")
    parser.add_argument("--wind-csv", type=Path, help="41001h2023.csv from the historical wind test")
    parser.add_argument("--field-csv", type=Path, help="time-ordered CSV, UTC timestamp in the first column")
    parser.add_argument("--field-column", help="numeric CSV column for the lossless field suite")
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
    if args.smoke:
        cases = {"smoke": [("smoke", 1), ("smoke", 2048)]}
        args.rounds = 1
    for name, grid in cases.items():
        cases[name] = [(s, w) for s, w in grid if (not args.shape or s in args.shape)
                       and (not args.batch or w in args.batch)]
    if not any(cases.values()):
        parser.error("no cases selected")
    if cases.get("field"):
        if not args.field_csv or not args.field_csv.is_file() or not args.field_column:
            parser.error("--suite field needs --field-csv and --field-column")
        env.update(QV_FIELD_CSV=str(args.field_csv.resolve()), QV_FIELD_COLUMN=args.field_column)
    if any(shape == "wind" for selected in cases.values() for shape, _ in selected):
        if not args.wind_csv or not args.wind_csv.is_file():
            parser.error("the wind dataset needs --wind-csv")
        env["QV_WIND_CSV"] = str(args.wind_csv.resolve())
        env["QV_BENCH_WIND_PARTITION"] = f"{args.wind_partition_days * 24}h"
        env["QV_BENCH_WIND_COMMIT_TIMING"] = "1" if args.wind_commit_timing else "0"
    output = args.out.open("x", encoding="utf-8") if args.out else contextlib.nullcontext(sys.stdout)
    mismatches = 0
    with output as stream, tempfile.TemporaryDirectory(prefix="qv-batch-build-") as tmp:
        folder = Path(tmp)
        current = build(folder, env)
        versions = [("v1", "v1", current), ("v2", "v2", current)]
        if args.compare_ref:
            baseline_dir = folder / "baseline"
            baseline_dir.mkdir()
            baseline = build(baseline_dir, env, export_revision(args.compare_ref, baseline_dir))
            versions = [("v2-before", "v2", baseline), ("v2-after", "v2", current), ("v1", "v1", baseline)]
        if args.engine:
            versions = [version for version in versions if version[1] == args.engine]
        grid = [(name, shape, batch) for name, selected in cases.items() for shape, batch in selected]
        for t in range(args.rounds):
            for (name, shape, batch), order in round_cases(grid, versions, t):
                for label, engine, exe in order:
                    row = trial(exe, engine, shape, name, batch, env)
                    row.update(Round=t+1, Suite=name)
                    if args.compare_ref:
                        row["Build"] = label
                    if shape == "wind":
                        row["WindCommitTimingEnabled"] = args.wind_commit_timing
                        if engine == "v2":
                            row["WindPartitionDays"] = args.wind_partition_days
                    print(json.dumps(row, separators=(",", ":")), file=stream, flush=True)
                    if row["Error"]:
                        mismatches += 1
                        print(f"{label} {shape} {batch}: {row['Error']}", file=sys.stderr)
            print(f"round {t+1} complete", file=sys.stderr)
    if mismatches:
        print(f"{mismatches} completed trials differed from the expected time/value model.", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
