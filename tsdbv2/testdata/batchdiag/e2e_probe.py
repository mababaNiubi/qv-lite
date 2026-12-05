"""Run one single-variable V2 control in a temporary Go build overlay."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
PKG = ROOT / "tsdbv2"

def replace(overlays, tmp, name, before, after):
    path = PKG / name
    code = path.read_text(encoding="utf-8")
    if code.count(before) != 1:
        raise RuntimeError(f"{name} differs from the source measured at 919f0cf")
    copy = tmp / name
    copy.write_text(code.replace(before, after), encoding="utf-8")
    overlays[str(path)] = str(copy)

def overlay_for(variant, tmp):
    files = {}
    if variant in ("merge", "merge-reserve"):
        replace(files, tmp, "query.go", "return mergeSamples(srcs), nil",
                "return diagnosticMerge(srcs), nil")
        files[str(PKG / "diag_disjoint_query.go")] = str(HERE / "disjoint.go.in")
        if variant == "merge-reserve":
            path = tmp / "query.go"
            code = path.read_text(encoding="utf-8")
            if code.count("var all []Sample") != 1:
                raise RuntimeError("cannot identify the result buffer")
            # The exact count is known only for the full-day benchmark.
            path.write_text(code.replace("var all []Sample", "all := make([]Sample, 0, 86_400_000)"),
                            encoding="utf-8")
    elif variant == "wal":
        before = ("for _, sp := range blk.batches {\n"
                  "\t\tblockTouched = db.appendBatch(m, blk.pts[sp.start:sp.start+sp.count:sp.start+sp.count], blockTouched)\n"
                  "\t}")
        replace(files, tmp, "write.go", before,
                "blockTouched = db.appendBatch(m, blk.pts, blockTouched)")
    elif variant == "group":
        replace(files, tmp, "part_format.go", "flushGroupRows   = 512", "flushGroupRows   = 4096")
    path = tmp / "overlay.json"
    path.write_text(json.dumps({"Replace": files}), encoding="utf-8")
    return path

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("variant", choices=("baseline", "merge", "merge-reserve", "wal", "group"))
    parser.add_argument("--build-only", action="store_true", help="compile the benchmark without running it")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="qv-e2e-probe-") as tmp:
        folder = Path(tmp)
        path = overlay_for(args.variant, folder)
        cmd = ["go", "test", "-overlay", str(path)]
        if args.build_only:
            cmd += ["-c", "-o", str(folder / "probe.test")]
        else:
            cmd += ["-run", "^$", "-bench", "^BenchmarkE2E_WriteAndQuery$",
                    "-benchtime=1x", "-count=1", "-timeout=30m", "-v"]
        subprocess.run(cmd + ["./tsdbv2"], cwd=ROOT, env=dict(os.environ, GOMAXPROCS="4", QV2_AB="1"),
                       check=True)

if __name__ == "__main__":
    main()
