"""Measure the 2017 field window once on the current V2 automatic seal path."""
import argparse
import gzip
import json
import os
import platform
import subprocess
import tempfile
from pathlib import Path

from overlay import instrument
from panel import DEFAULT_CACHE, NAME, REPO, sha
from run import disk
from summarize import summarize


def replay(cache, out):
    forecast = json.loads((cache / "forecast.json").read_bytes())
    if sha(cache / (NAME + ".bin")) != forecast["panel"]["panel_sha256"]:
        raise ValueError("input differs from the forecast")
    with tempfile.TemporaryDirectory(prefix="qv-ingest-waits-") as tmp:
        job = Path(tmp)
        overlay = instrument(job)
        env = dict(os.environ, QV_WAIT_JOB=str(job), QV_PROFILE_INPUT=str(cache), GOMAXPROCS="4", GOWORK="off")
        subprocess.run(["go", "test", "-p=1", "-overlay", str(overlay), "-run", "^TestAutomaticSealWaits$",
                        "-count=1", "-timeout=10m", "-v", "./tsdbv2"], cwd=REPO, env=env, check=True)
        trace = json.loads((job / "trace.json").read_bytes())
        evidence = dict(
            engine=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
            go=subprocess.check_output(["go", "version"], text=True).strip(), platform=platform.platform(),
            forecast=forecast, trace=trace, disk=disk(job, trace),
        )
    out.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(evidence, separators=(",", ":")).encode()
    (out / "trace.json.gz").write_bytes(gzip.compress(payload, mtime=0))
    report = summarize(evidence)
    (out / "receipt.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    parser.add_argument("--out", type=Path, default=DEFAULT_CACHE / "run")
    args = parser.parse_args()
    replay(args.cache.resolve(), args.out.resolve())
