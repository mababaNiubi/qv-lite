"""Compare one writer change in paired fresh databases on the pinned BDG2017 input."""
import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import REPO, STORE, disk, sha, write_overlay

ORDER = [("stock", "candidate"), ("candidate", "stock"),
         ("candidate", "stock"), ("stock", "candidate")]
GUARDS = ["ArrivalReplayHandoff", "RunsByArrival", "LateAndDuplicateTimestamps",
          "WALCoalescedBlockRecovery", "MergeLateAndDuplicateRows",
          "CrashAtEveryCommitStep", "ExpireDoesNotRepublishRows"]
ENV = dict(os.environ, GOMAXPROCS="4", GOWORK="off")


def replace_once(code, old, new):
    if code.count(old) != 1:
        raise ValueError(f"expected one probe location: {old}")
    return code.replace(old, new)


def prepare_overlay(base, arm):
    base.mkdir()
    src = base / "tsdbv2"
    src.mkdir()
    for name in ["write.go", "memtable.go", "engine.go"]:
        (src / name).write_bytes((STORE / name).read_bytes().replace(b"\r\n", b"\n"))
    if arm == "candidate":
        subprocess.run(["git", "apply", "--whitespace=nowarn", "-"], cwd=base, check=True,
                       input=(HERE / "candidate.patch").read_bytes().replace(b"\r\n", b"\n"))
        if "b.wLastTs = ts" not in (src / "memtable.go").read_text(encoding="utf-8"):
            raise ValueError("candidate patch was skipped")

    # Read the clock once at each boundary of an entire block on both arms.
    path = src / "write.go"
    code = replace_once(path.read_text(encoding="utf-8"), "\tstart := 0\n",
                        "\tloopStart := monotonicNanos()\n\tstart := 0\n")
    code = replace_once(code, "\tif profile != nil {\n\t\tnow := threadCycles()",
                        "\tdb.arrivalLoopNS += monotonicNanos() - loopStart\n\tdb.arrivalBlocks++\n"
                        "\tif profile != nil {\n\t\tnow := threadCycles()")
    path.write_text(code, encoding="utf-8")
    path = src / "engine.go"
    code = replace_once(path.read_text(encoding="utf-8"), "\tstats   Stats\n}",
                        "\tstats   Stats\n\tarrivalLoopNS int64\n\tarrivalBlocks int\n}")
    path.write_text(code, encoding="utf-8")
    overlay = write_overlay(base)
    mapping = json.loads(overlay.read_bytes())["Replace"]
    for path in src.glob("*.go"):
        mapping[str(STORE / path.name)] = str(path)
    for path in HERE.glob("*_test.go"):
        mapping[str(STORE / ("arrival_" + path.name))] = str(path)
    mapping[str(STORE / "arrival_reads_test.go")] = str(HERE.parent / "clock_steps/read_test.go.in")
    overlay.write_text(json.dumps({"Replace": mapping}), encoding="utf-8")
    return overlay


def build(base, arm):
    overlay = prepare_overlay(base, arm)
    binary = base / "arrival.test.exe"
    subprocess.run(["go", "test", "-p=1", "-c", "-overlay", str(overlay), "-o", str(binary),
                    "./tsdbv2"], cwd=REPO, env=ENV, check=True)
    return binary


def check(binary, tests, **env):
    subprocess.run([str(binary), "-test.run", "^Test(" + "|".join(tests) + ")$", "-test.timeout=6m"],
                   cwd=STORE, env=dict(ENV, **env), check=True)


def fingerprint(root, paths):
    # Include normalized relative names and fixed-width hashes, in filename order.
    h = hashlib.sha256()
    for p in paths:
        h.update(p.relative_to(root).as_posix().encode("utf-8") + b"\0")
        h.update(bytes.fromhex(sha(p)))
    return h.hexdigest()


def measure(binary, source, workload):
    with tempfile.TemporaryDirectory(prefix="qv-arrival-db-") as tmp:
        job = Path(tmp)
        check(binary, ["ArrivalStudy"], QV_ARRIVAL_JOB=tmp, QV_PROFILE_INPUT=str(source.parent),
              QV_ARRIVAL_WORKLOAD=workload)
        result = json.loads((job / "result.json").read_bytes())
        if (result["Rows"] != result["Checked"] or result["Rows"] != 13255006
                or result["Tags"] != (1552 if workload == "field" else 1)):
            raise ValueError("unexpected workload or incomplete read-back")
        result["Disk"] = disk(job, result)
        root = job / "db"
        files = sorted(p for p in root.rglob("*") if p.is_file() and p.suffix != ".wal")
        result["FinalSHA256"] = fingerprint(root, files)
        result["DataSHA256"] = fingerprint(root, [p for p in files if p.suffix == ".qvp"])
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="pinned bdg-2017.bin")
    parser.add_argument("--output", type=Path, required=True, help="new JSON receipt path")
    args = parser.parse_args()
    source, output = args.input.resolve(), args.output.resolve()
    pin = json.loads((HERE.parent / "ingest_waits/receipt.json").read_bytes())["forecast"]["panel"]
    if os.name != "nt" or source.name != "bdg-2017.bin" or sha(source) != pin["panel_sha256"]:
        raise ValueError("the archived comparison uses Windows process CPU clocks and the pinned panel")
    # Each successful arm is checkpointed. Never mix a previous run into a new one.
    with output.open("x", encoding="utf-8") as f:
        f.write("{}\n")
    receipt = dict(engine=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                   go=subprocess.check_output(["go", "version"], text=True).strip(),
                   system=platform.platform(), cpu=platform.processor(), gomaxprocs=4, batch=512,
                   input=pin, patch_sha256=hashlib.sha256((HERE / "candidate.patch").read_bytes()
                                                         .replace(b"\r\n", b"\n")).hexdigest(),
                   guards=GUARDS, preflight={}, runs=[])

    def save():
        tmp = output.with_suffix(output.suffix + ".tmp")
        tmp.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
        tmp.replace(output)

    with tempfile.TemporaryDirectory(prefix="qv-arrival-build-") as tmp:
        binaries = {}
        for arm in ORDER[0]:
            base = Path(tmp) / arm
            binaries[arm] = build(base, arm)
            check(binaries[arm], GUARDS)
            heap_path = base / "heap.json"
            check(binaries[arm], ["ArrivalHeap"], QV_ARRIVAL_HEAP=str(heap_path))
            receipt["preflight"][arm] = dict(guards_passed=True, heap=json.loads(heap_path.read_bytes()))
            save()
            print(arm, "preflight", receipt["preflight"][arm], flush=True)
        for workload in ["field", "single"]:
            for pair, order in enumerate(ORDER, 1):
                for arm in order:
                    result = measure(binaries[arm], source, workload)
                    receipt["runs"].append(dict(workload=workload, pair=pair, arm=arm, **result))
                    save()
                    print(workload, pair, arm, "wall ns", result["WallNS"], "loop ns", result["LoopNS"],
                          "final bytes", result["Disk"]["final"], flush=True)


if __name__ == "__main__":
    main()
