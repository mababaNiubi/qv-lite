"""Bounded comparison of the two order checks on the pinned field input."""
import argparse
import gzip
import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "last_timestamp"))
from run_study import ENV, REPO, STORE, check, disk, fingerprint, replace_once, sha, write_overlay

BASE = "f17a07f"
CHANGED = ("memtable.go", "write.go", "runs_test.go")
CACHE = REPO / "bin/audit/v2spike/ingest-waits"


def build(base, patch=None, frame=None):
    src = base / "tsdbv2"
    src.mkdir(parents=True)
    for name in (*CHANGED, "frame.go"):
        code = subprocess.check_output(["git", "show", f"{BASE}:tsdbv2/{name}"], cwd=REPO)
        (src / name).write_bytes(code.replace(b"\r\n", b"\n"))
    if patch:
        subprocess.run(["git", "apply", "--whitespace=nowarn", "-"], cwd=base, input=patch, check=True)
    if frame is not None:
        (src / "frame.go").write_bytes(frame)
    spec = write_overlay(base)
    mapping = json.loads(spec.read_bytes())["Replace"]
    for file in src.glob("*.go"):
        mapping[str(STORE / file.name)] = str(file)
    # The reused last_timestamp fixture also declares an earlier test that
    # references these counters. Only the built-in thread cycle probe runs here.
    engine = STORE / "engine.go"
    code = replace_once(engine.read_text(encoding="utf-8"), "\tstats   Stats\n}",
                        "\tstats   Stats\n\tarrivalLoopNS int64\n\tarrivalBlocks int\n}")
    (base / "engine.go").write_text(code, encoding="utf-8")
    mapping[str(engine)] = str(base / "engine.go")
    for name in ("invariants_test.go", "study_test.go"):
        mapping[str(STORE / ("arrival_" + name))] = str(HERE.parent / "last_timestamp" / name)
    mapping[str(STORE / "order_reads_test.go")] = str(HERE.parent / "clock_steps/read_test.go.in")
    mapping[str(STORE / "order_write_cost_test.go")] = str(HERE / "probe_test.go")
    spec.write_text(json.dumps({"Replace": mapping}), encoding="utf-8")
    binary = base / "order.test.exe"
    subprocess.run(["go", "test", "-p=1", "-c", "-overlay", str(spec), "-o", str(binary), "./tsdbv2"],
                   cwd=REPO, env=ENV, check=True)
    return binary


def window(exe, workload, cache):
    with tempfile.TemporaryDirectory(prefix="qv-order-db-") as tmp:
        job = Path(tmp)
        check(exe, ["OrderWriteCost"], QV_ORDER_JOB=tmp, QV_ORDER_CASE=workload, QV_PROFILE_INPUT=str(cache))
        r = json.loads((job / "result.json").read_bytes())
        if not r["LoopCycles"] or r["Rows"] != r["Checked"]:
            raise ValueError("missing thread cycles or incomplete read-back")
        r["Disk"] = disk(job, r)
        root = job / "db"
        r["FinalSHA256"] = fingerprint(root, sorted(p for p in root.rglob("*") if p.is_file() and p.suffix != ".wal"))
        return r


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=CACHE)
    parser.add_argument("--patch", type=Path, default=HERE / "candidate.patch.gz",
                        help="plain or gzipped diff relative to the baseline")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--wal-frame", action="store_true", help="compare just the current WAL builder on field/512")
    args = parser.parse_args()
    expected = json.loads((HERE.parent / "ingest_waits/receipt.json").read_bytes())["forecast"]["panel"]
    if os.name != "nt" or sha(args.cache / "bdg-2017.bin") != expected["panel_sha256"]:
        raise ValueError("expected the pinned input and Windows thread cycle counter")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if args.wal_frame:
        frame = (STORE / "frame.go").read_bytes().replace(b"\r\n", b"\n")
        result = dict(base=BASE, frame_sha256=hashlib.sha256(frame).hexdigest(), panel=expected,
                      gomaxprocs=4, go=subprocess.check_output(["go", "version"], text=True).strip(), runs=[])
        with tempfile.TemporaryDirectory(prefix="qv-frame-chain-") as tmp:
            base = Path(tmp)
            binaries = {arm: build(base / arm, frame=src) for arm, src in [("base", None), ("current", frame)]}
            for arm, binary in binaries.items():
                result["runs"].append(dict(arm=arm, **window(binary, "field", args.cache.resolve())))
        (out / "frame_chain.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        return
    patch = args.patch.read_bytes()
    if args.patch.suffix == ".gz":
        patch = gzip.decompress(patch)
    patch = patch.replace(b"\r\n", b"\n")
    if not patch:
        raise ValueError("empty candidate")
    (out / "candidate.patch.gz").write_bytes(gzip.compress(patch, mtime=0))
    report = dict(base=BASE, patch_sha256=hashlib.sha256(patch).hexdigest(), panel=expected, gomaxprocs=4,
                  go=subprocess.check_output(["go", "version"], text=True).strip(), system=platform.platform(), runs=[])
    schedule = [("field", "base"), ("field", "candidate"), ("field", "candidate"), ("field", "base"),
                ("single", "base"), ("single", "candidate"), ("backfill", "candidate"), ("backfill", "base")]
    with tempfile.TemporaryDirectory(prefix="qv-order-build-") as tmp:
        bins = {arm: build(Path(tmp) / arm, changes) for arm, changes in [("base", None), ("candidate", patch)]}
        for exe in bins.values():
            check(exe, ["ArrivalReplayHandoff", "RunsByArrival", "WALCoalescedBlockRecovery", "CrashAtEveryCommitStep"])
        for workload, arm in schedule:
            r = window(bins[arm], workload, args.cache.resolve())
            report["runs"].append(dict(workload=workload, arm=arm, **r))
            (out / "measurements.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            print(workload, arm, "cycles/point", round(r["LoopCycles"]/r["Rows"], 2),
                  "admit ms", round(r["AdmitNS"]/1e6), "wall ms", round(r["WallNS"]/1e6), flush=True)


if __name__ == "__main__":
    main()
