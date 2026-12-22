"""Compare outer Zstd levels on identical V2 source and QVC value columns."""
import argparse
import json
import os
from pathlib import Path
import tempfile

from run import build, export_revision, round_cases, trial


def set_level(source, level):
    path = source / "tsdbv2/part_compression.go"
    code = path.read_text(encoding="utf-8")
    fixed = "WithEncoderLevel(zstd.SpeedDefault)"
    if code.count(fixed) == 1:
        path.write_text(code.replace(fixed, f"WithEncoderLevel(zstd.{level})"), encoding="utf-8")
        return
    path = source / "tsdbv2/part_store.go"
    code = path.read_text(encoding="utf-8")
    settings = ["newFrameEncoder(zstd.SpeedDefault)", "newFrameEncoder(zstd.SpeedFastest)"]
    if any(code.count(setting) != 1 for setting in settings):
        raise RuntimeError("could not identify the frame encoder pools in this revision")
    for setting in settings:
        code = code.replace(setting, f"newFrameEncoder(zstd.{level})")
    path.write_text(code, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision")
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--wind-csv", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if args.rounds < 1 or not args.wind_csv.is_file():
        parser.error("expected a positive round count and a local NOAA 41001 CSV")
    env = dict(os.environ, GOMAXPROCS="4", QV_WIND_CSV=str(args.wind_csv.resolve()),
               QV_BENCH_WIND_PARTITION="744h", QV_BENCH_WIND_COMMIT_TIMING="1")
    cases = [("capacity", s, 512) for s in ("dense", "steady", "noise", "cardinality", "wind")]
    cases.extend(("exact", s, 512) for s in ("wave", "ieee", "wind"))
    levels = ["SpeedFastest", "SpeedDefault", "SpeedBetterCompression"]
    with args.out.open("x", encoding="utf-8") as out, tempfile.TemporaryDirectory(prefix="qv-level-") as tmp:
        binaries = {}
        for level in levels:
            folder = Path(tmp) / level
            folder.mkdir()
            source = export_revision(args.revision, folder)
            set_level(source, level)
            binaries[level] = build(folder, env, source)
        for i in range(args.rounds):
            for (suite, shape, batch), order in round_cases(cases, levels, i):
                for level in order:
                    row = trial(binaries[level], "v2", shape, suite, batch, env)
                    if row["Error"]:
                        raise ValueError(row["Error"])
                    row.update(Round=i+1, Level=level, Suite=suite)
                    print(json.dumps(row, separators=(",", ":")), file=out, flush=True)
            print(f"round {i+1} complete", flush=True)


if __name__ == "__main__":
    main()
