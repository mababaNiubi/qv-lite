"""Create the recorded-results archive or check a copy against its entry hashes."""
import argparse
import hashlib
import json
from pathlib import Path
import zipfile
from build import HERE
from fields import sha
from summarize import summarize
from extra import summarize_extra
from soak_repeat import summarize as summarize_soak
from report import render
from followup_report import append_results

def verify_archive(path):
    with zipfile.ZipFile(path) as archive:
        lock = json.loads(archive.read("evidence-lock.json"))
        expected = set(lock["files"]) | {"evidence-lock.json"}
        if set(archive.namelist()) != expected or len(archive.namelist()) != len(expected):
            raise ValueError("unexpected or duplicate archive member")
        for name, digest in lock["files"].items():
            with archive.open(name) as evidence:
                if hashlib.file_digest(evidence, "sha256").hexdigest() != digest:
                    raise ValueError("evidence hash mismatch: " + name)
    return lock

def package():
    summarize();summarize_extra();summarize_soak();render();append_results()
    if not (HERE/"validation.txt").read_text(encoding="utf-8").rstrip().endswith("PASS"):
        raise ValueError("missing validation")
    if "PASS" not in (HERE/"exception-tests.txt").read_text(encoding="utf-8"):raise ValueError("exception stream validation")
    frozen=json.loads((HERE/"freeze.json").read_text())
    for n,h in frozen.items():
        if n!="schedule" and sha(HERE/n)!=h:raise ValueError("changed suite: "+n)
    names=[
        "host.json","inputs.json","panel-inputs.json","freeze.json","panel-freeze.json","extra-freeze.json",
        "plan.json","panel-plan.json","extra-plan.json","smoke-plan.json","smoke.jsonl","raw.jsonl","panel-raw.jsonl","extra-raw.jsonl",
        "attempts.json","soak-watch.jsonl","correctness.txt","validation.txt","exception-tests.txt","summary.json",
        "cells.csv","tails.csv","windows.csv","stages.csv","layout.csv","files.csv","ablation.csv","peak-ranges.csv",
        "soak-repeat.jsonl","repeat-watch.jsonl","soak-details.csv"]
    summary=json.loads((HERE/"summary.json").read_text())
    if summary["panel_trials"]==0:raise ValueError("missing multi-sensor results")
    extra=[json.loads(l) for l in (HERE/"extra-raw.jsonl").read_text().splitlines()]
    more=[json.loads(l) for l in (HERE/"soak-repeat.jsonl").read_text().splitlines()]
    meta=dict(core=summary["core_trials"],panels=summary["panel_trials"],followup=len(extra),extra_soak=len(more),
              fully_checked_rows=summary["scanned_rows"]+sum(x["Checked"] for x in extra+more),
              files={n:sha(HERE/n) for n in names})
    (HERE/"evidence-lock.json").write_text(json.dumps(meta,indent=2),encoding="utf-8")
    names.append("evidence-lock.json")
    path=HERE/"evidence.zip"
    with zipfile.ZipFile(path,"w",compression=zipfile.ZIP_DEFLATED,compresslevel=6) as z:
        for n in names:z.write(HERE/n,n)
    verify_archive(path)
    print("evidence",path.stat().st_size,sha(path),"validated rows",meta["fully_checked_rows"])

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", type=Path, metavar="ZIP")
    args = parser.parse_args()
    if args.verify:
        lock = verify_archive(args.verify)
        print("verified", len(lock["files"]), "files;", lock["fully_checked_rows"], "checked rows")
    else:
        package()
