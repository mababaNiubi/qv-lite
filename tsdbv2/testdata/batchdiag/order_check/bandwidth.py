"""One stock-V2 counterfactual on the existing wait trace, with a shared byte budget."""
import argparse
import gzip
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "ingest_waits"))
from overlay import instrument
from panel import DEFAULT_CACHE, NAME, REPO, sha
from run import STORE, disk
from summarize import summarize


def overlay(base):
    path = instrument(base)
    paths = json.loads(path.read_bytes())["Replace"]
    # This device comparison used the shipping frame builder before the
    # byte-identical lazy time-column change in the same research record.
    frame = base / "stock_frame.go"
    frame.write_bytes(subprocess.check_output(["git", "show", "f17a07f:tsdbv2/frame.go"], cwd=REPO))
    paths[str(STORE / "frame.go")] = str(frame)

    def edit(name, changes):
        src = STORE / name
        code = Path(paths.get(str(src), src)).read_text(encoding="utf-8")
        for old, new in changes:
            if code.count(old) != 1:
                raise ValueError(f"expected one observation site: {name}: {old}")
            code = code.replace(old, new)
        dest = base / ("limited_" + name)
        dest.write_text(code, encoding="utf-8")
        paths[str(src)] = str(dest)

    edit("wal.go", [("n, err := w.f.Write(frames)",
                     "reserveWriteBytes(int64(len(frames)), true)\n\tn, err := w.f.Write(frames)")])
    edit("archive.go", [("if err := img.appendTo(fd, start);",
                         "reserveWriteBytes(img.size, false)\n\t\tif err := img.appendTo(fd, start);")])
    edit("study_waits_test.go", [
        ("type waitRun struct {", "type waitRun struct {\n\tBudget *writeBudget"),
        ("r.Start = monotonicNanos()", "r.Budget = new(writeBudget)\n\tactiveWriteBudget.Store(r.Budget)\n"
         "\tdefer activeWriteBudget.Store(nil)\n\tr.Start = monotonicNanos()"),
        ("r.Synced = monotonicNanos()", "r.Synced = monotonicNanos()\n\tactiveWriteBudget.Store(nil)"),
    ])
    paths[str(STORE / "shared_write_budget.go")] = str(HERE / "bandwidth.go.in")
    path.write_text(json.dumps({"Replace": paths}), encoding="utf-8")
    return path


def capture(cache, out):
    previous = json.loads((HERE.parent / "ingest_waits/receipt.json").read_bytes())
    forecast = previous["forecast"]
    if sha(cache / (NAME + ".bin")) != forecast["panel"]["panel_sha256"]:
        raise ValueError("expected the pinned field data")
    with tempfile.TemporaryDirectory(prefix="qv-shared-disk-") as tmp:
        base = Path(tmp)
        spec = overlay(base)
        env = dict(os.environ, GOWORK="off", GOMAXPROCS="4", QV_WAIT_JOB=tmp, QV_PROFILE_INPUT=str(cache))
        subprocess.run(["go", "test", "-p=1", "-overlay", str(spec), "-count=1",
                        "-run", "^TestAutomaticSealWaits$", "./tsdbv2"], env=env, cwd=REPO, check=True)
        t = json.loads((base / "trace.json").read_bytes())
        measured = dict(engine=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                        go=subprocess.check_output(["go", "version"], text=True).strip(), platform=platform.platform(),
                        forecast=forecast, trace=t, disk=disk(base, t), rate_bytes_s=32 << 20, burst_bytes=1 << 20)
    result = summarize(measured)
    lanes = t["Budget"]
    if (lanes["WAL"]["Bytes"] != result["wal_bytes"] or lanes["WAL"]["Calls"] != result["wal_writes"]
            or lanes["QVP"]["Bytes"] != t["Stats"]["PartBytes"] or lanes["QVP"]["Calls"] != t["Stats"]["PartsWritten"]):
        raise ValueError("charged bytes or writes differ from the real files")
    charged = lanes["WAL"]["Bytes"] + lanes["QVP"]["Bytes"]
    if charged > measured["burst_bytes"] + result["ns"]["write_flush_sync"]*measured["rate_bytes_s"]//10**9:
        raise ValueError("exceeded shared byte budget")
    result.update(rate_bytes_s=measured["rate_bytes_s"], burst_bytes=measured["burst_bytes"], lanes=lanes)
    out.mkdir(parents=True, exist_ok=True)
    (out / "bandwidth_trace.json.gz").write_bytes(gzip.compress(json.dumps(measured, separators=(",", ":")).encode(), mtime=0))
    (out / "bandwidth.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print("shared write budget, elapsed ns", result["ns"]["write_flush_sync"], "lanes", lanes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    parser.add_argument("--out", type=Path, default=DEFAULT_CACHE / "order-check")
    args = parser.parse_args()
    capture(args.cache.resolve(), args.out.resolve())
