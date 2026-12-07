"""Replay stock V2 until a one-second post-admission tail or four field windows."""
import argparse
import gzip
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

from stages import report

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "last_timestamp"))
from run_study import ENV, REPO, STORE, check, disk, fingerprint, prepare_overlay, replace_once, sha

CACHE = REPO / "bin/audit/v2spike/ingest-waits"


def build(base):
    overlay = prepare_overlay(base, "stock")
    paths = json.loads(overlay.read_bytes())["Replace"]

    def edit(name, changes):
        src = STORE / name
        code = Path(paths.get(str(src), src)).read_text(encoding="utf-8")
        for before, after in changes:
            code = replace_once(code, before, after)
        dest = base / name
        dest.write_text(code, encoding="utf-8")
        paths[str(src)] = str(dest)

    edit("flush.go", [
        ("db.sealMu.Lock()\n\terr := db.sealActive()",
         "if t := activeTail.Load(); t != nil { t.Published = monotonicNanos() }\n"
         "\tdb.sealMu.Lock()\n\terr := db.sealActive()"),
        ("db.sealMu.Unlock()\n\tif err != nil {", "db.sealMu.Unlock()\n"
         "\tif t := activeTail.Load(); t != nil { t.Sealed = monotonicNanos() }\n\tif err != nil {"),
    ])
    edit("commit.go", [
        ("if err := db.hook(StepSealed);", "recordTailTable(m)\n\tif err := db.hook(StepSealed);"),
        ("pool := db.parts.compressionPool()", 'recordTailEdge("catalog_ready")\n\tpool := db.parts.compressionPool()'),
        ("defer abortWriters(writers)", 'recordTailEdge("rows_encoded")\n\tdefer abortWriters(writers)'),
    ])
    edit("archive.go", [
        ("if err := img.appendTo(fd, start);",
         'if err := timeTailFile("archive_write", func() error { return img.appendTo(fd, start) });'),
        ("return fd.Sync()", 'return timeTailFile("archive_sync", fd.Sync)'),
    ])
    edit("manifest.go", [
        ("m.appendErr = m.f.Sync()", 'm.appendErr = timeTailFile("manifest_sync", m.f.Sync)'),
    ])
    paths[str(STORE / "flush_tail_observer.go")] = str(HERE / "observer.go.in")
    paths[str(STORE / "flush_tail_test.go")] = str(HERE / "probe_test.go")
    overlay.write_text(json.dumps({"Replace": paths}), encoding="utf-8")
    binary = base / "tail.test.exe"
    subprocess.run(["go", "test", "-p=1", "-c", "-overlay", str(overlay), "-o", str(binary), "./tsdbv2"],
                   cwd=REPO, env=ENV, check=True)
    return binary


def capture(cache, out):
    prior = json.loads((HERE.parent / "last_timestamp/measurements.json").read_bytes())
    reference = next(w for w in prior["runs"] if w["workload"] == "field" and w["arm"] == "stock")
    pin = prior["input"]
    if os.name != "nt" or sha(cache / "bdg-2017.bin") != pin["panel_sha256"]:
        raise ValueError("expected the pinned field panel and Windows process CPU clock")
    out.mkdir(parents=True, exist_ok=True)
    study = dict(engine=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                 go=subprocess.check_output(["go", "version"], text=True).strip(), system=platform.platform(),
                 input=pin, batch=512, gomaxprocs=4, budget=dict(threshold_ns=1_000_000_000, max_windows=4),
                 windows=[])
    with tempfile.TemporaryDirectory(prefix="qv-tail-build-") as tmp:
        binary = build(Path(tmp) / "stock")
        for i in range(study["budget"]["max_windows"]):
            with tempfile.TemporaryDirectory(prefix="qv-tail-field-") as window:
                job = Path(window)
                check(binary, ["FlushTailWindow"], QV_TAIL_JOB=window, QV_PROFILE_INPUT=str(cache))
                w = json.loads((job / "result.json").read_bytes())
                w["Disk"] = disk(job, w)
                root = job / "db"
                files = sorted(p for p in root.rglob("*") if p.is_file() and p.suffix != ".wal")
                w["FinalSHA256"] = fingerprint(root, files)
            study["windows"].append(w)
            raw = json.dumps(study, separators=(",", ":")).encode()
            (out / "trace.json.gz").write_bytes(gzip.compress(raw, mtime=0))
            if (w["Rows"] != pin["rows"] or w["Tags"] != pin["tags"]
                    or w["FinalSHA256"] != reference["FinalSHA256"]):
                raise ValueError("input or compacted field database differs from the earlier stock run")
            summary = report(study)
            (out / "receipt.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            tail = summary["windows"][-1]
            print(f"window {i+1}: tail {tail['tail_ns']/1e6:.3f} ms, "
                  f"commit wait {tail['wait_commits_ns']/1e6:.3f} ms, {summary['outcome']}", flush=True)
            if summary["outcome"] == "captured":
                break


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=CACHE)
    parser.add_argument("--out", type=Path, default=CACHE / "flush-tail")
    args = parser.parse_args()
    capture(args.cache.resolve(), args.out.resolve())
