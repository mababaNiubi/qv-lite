"""Replay the same scheduled mixed-load test against two or more Git revisions."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from run import ROOT, export_revision


def build(ref, folder, env):
    folder.mkdir()
    source = export_revision(ref, folder)
    driver = ROOT / "tsdbv2"
    files = ("mixedload_test.go", "mixed_latency_test.go")
    overlay = folder / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(source / "tsdbv2" / name): str(driver / name) for name in files
    }}), encoding="utf-8")
    binary = folder / ("mixed.test.exe" if os.name == "nt" else "mixed.test")
    subprocess.run(["go", "test", "-overlay", str(overlay), "-c", "-o", str(binary),
                    "./tsdbv2"], cwd=source, env=env, check=True)
    return binary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("refs", nargs="+", help="Git revisions, in baseline-first order")
    parser.add_argument("--case", action="append", choices=("steady", "cardinality"))
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--timer-control", action="store_true")
    parser.add_argument("--out", required=True, type=Path, help="new JSONL output file")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    env = dict(os.environ, GOMAXPROCS="4", QV2_AB="1",
               QV2_TIMER_CONTROL="1" if args.timer_control else "0")
    refs = [subprocess.check_output(["git", "rev-parse", "--verify", "--end-of-options",
                                     ref + "^{commit}"], cwd=ROOT, text=True).strip() for ref in args.refs]
    if len(set(refs)) != len(refs):
        parser.error("each revision must be distinct")
    with args.out.open("x", encoding="utf-8") as dest, tempfile.TemporaryDirectory(prefix="qv-mixed-") as tmp:
        binaries = {ref: build(ref, Path(tmp) / ref, env) for ref in refs}
        for i in range(args.rounds):
            order = refs[i % len(refs):] + refs[:i % len(refs)]
            if len(refs) > 2 and i // len(refs) % 2:
                order.reverse()
            for case in args.case or ("steady", "cardinality"):
                for ref in order:
                    cmd = [str(binaries[ref]), "-test.run=^TestStorageMixedLoad$/" + case + "$",
                           "-test.count=1", "-test.v"]
                    proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)
                    if proc.returncode:
                        raise RuntimeError(proc.stdout + proc.stderr)
                    marker = "STORAGE_LOAD " + case + " "
                    line, = [line for line in proc.stdout.splitlines() if marker in line]
                    row = json.loads(line.split(marker, 1)[1])
                    row.update(Revision=ref, Round=i+1, Suite=case)
                    print(json.dumps(row, separators=(",", ":")), file=dest, flush=True)
            print(f"round {i+1} complete", flush=True)


if __name__ == "__main__":
    main()
