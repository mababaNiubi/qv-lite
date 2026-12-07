"""Run one predeclared stock/candidate pair, only in the cell where selection differs."""
import argparse
import gzip
import json
import os
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

from model import ARCHIVES, HERE, QUARTER, REPO, results

CLOCK = HERE.parent / "clock_steps"
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import STORE, disk, sha, write_overlay


def build(base):
    overlay = write_overlay(base)
    mapping = json.loads(overlay.read_bytes())["Replace"]

    def edit(source, name, changes):
        code = source.read_text(encoding="utf-8")
        for old, new in changes:
            if code.count(old) != 1:
                raise ValueError(f"expected one hook in {name}: {old}")
            code = code.replace(old, new)
        dest = base / name
        dest.write_text(code, encoding="utf-8")
        mapping[str(STORE / name)] = str(dest)

    for name, source in {
        "schedule_selection.go": HERE / "selection.go.in",
        "schedule_checkpoint_test.go": HERE / "checkpoint_test.go",
        "schedule_observer.go": CLOCK / "observer.go.in",
        "schedule_reads_test.go": CLOCK / "read_test.go.in",
    }.items():
        mapping[str(STORE / name)] = str(source)
    edit(STORE / "merge.go", "merge.go", [
        ("merged, written, err := db.mergeParts","parts = scheduleInputs(parts, db.opts.MaxParts)\n\tmerged, written, err := db.mergeParts"),
        ("old := make(map[*part]bool","observeSchedule(parts, merged)\n\told := make(map[*part]bool"),
    ])
    edit(STORE / "part_writer.go", "part_writer.go", [("p.dir = pw.dir", "p.dir = pw.dir\n\tobserveClockExtent(pw)")])
    edit(STORE / "part_reader.go", "part_reader.go", [
        ("// For a fully covered single-series", "if countReadParts!=nil { (*countReadParts)++ };\n\t// For a fully covered single-series"),
        ("end := sort.Search(d.n,", "if countReadParts!=nil { (*countReadParts)++ };\n\tend := sort.Search(d.n,"),
    ])
    edit(CLOCK / "study_test.go.in", "schedule_study_test.go", [
        ("type clockStudy struct {","type clockStudy struct {\n Schedule scheduleEvidence"),
        ("MaxParts: 1,", "MaxParts: 32,"), ("65536 {", "16384 {"), ("start+65536", "start+16384"),
        ("db, err := Open(dbpath, opts)", 'boundedSelection = os.Getenv("QV_SCHEDULE_POLICY") == "candidate"; db, err := Open(dbpath, opts)'),
        ("begin := monotonicNanos()", "scheduleEvents=&r.Schedule.Events; cpuStart:=cpuNanos(); begin := monotonicNanos()"),
        ("r.Steady = db.Stats()", "r.Schedule.WriteCPU=cpuNanos()-cpuStart; scheduleEvents=nil; r.Steady = db.Stats()"),
        ("begin = monotonicNanos()", "inspectScheduleCheckpoint(t,db,opts,d,&r.Schedule); cpuStart=cpuNanos(); begin = monotonicNanos()"),
        ("r.FinalNS = monotonicNanos() - begin", "r.FinalNS = monotonicNanos() - begin; r.Schedule.FinalCPU=cpuNanos()-cpuStart"),
        # The terminal files and all visible samples are verified directly.
        ('range []string{"default", "off"}', 'range []string{}'),
    ])
    overlay.write_text(json.dumps({"Replace": mapping}), encoding="utf-8")
    binary = base / ("schedule.exe" if os.name == "nt" else "schedule")
    subprocess.run(
        ["go", "test", "-c", "-p=1", "-overlay", str(overlay), "-o", str(binary), "./tsdbv2"],
        cwd=REPO, env=dict(os.environ, GOWORK="off"), check=True,
    )
    return binary


def verify_run(r, prediction):
    schedule = r["Schedule"]
    events, want = defaultdict(list), defaultdict(list)
    for e in schedule["Events"]:
        events[e["PID"]].append((e["Parts"], e["InputRows"], e["OldInputRows"], e["WrittenRows"]))
    for e in prediction["events"]:
        want[e["pid"]].append((e["parts"], e["rows"], e["old"], e["rows"]))
    if events != want or r["Steady"]["Merges"] != prediction["merges"] or r["Checked"] != r["Rows"]:
        raise ValueError("row/merge prediction or bitwise readback disagrees")
    for state in (schedule["BeforeFinal"], schedule["Reopened"]):
        if state["Live"] != prediction["live"] or state["Files"] != prediction["files"]:
            raise ValueError("predicted live extent or file set differs")
    if schedule["Reopened"]["PhysicalQVP"] != schedule["Reopened"]["LiveQVP"]:
        raise ValueError("unexpected retired interior extents after recovery")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--archives", type=Path, default=ARCHIVES)
    ap.add_argument("--plan", type=Path, help="use the forecast saved by model.py")
    ap.add_argument("--output", type=Path, default=HERE / "pair.json")
    args = ap.parse_args()
    plan = json.loads(args.plan.read_bytes()) if args.plan else results(args.archives)
    case = next(c for c in plan["cases"] if c["name"] == QUARTER and c["limit"] == 32 and c["seal"] == 16384)
    case = json.loads(json.dumps(case))  # integer partition keys also round-trip through Go JSON
    panels = args.archives.resolve() / "sustained/panels"
    if sha(panels / (QUARTER + ".bin")) != case["source"]:
        raise ValueError("forecast input differs")
    with gzip.open(HERE.parent / "frame_cost/measurements.json.gz") as f:
        archived = next(w for w in json.load(f)["writes"]
                        if w["Name"] == QUARTER and w["MaxParts"] == 32 and w["Seal"] == 16384)
    proof = dict(
        engine=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
        go=subprocess.check_output(["go", "version"], text=True).strip(),
        verified_archived_jobs=plan["verified_archived_jobs"], forecast=case, runs={},
    )
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off")
    with tempfile.TemporaryDirectory(prefix="qv-schedule-") as tmp:
        base = Path(tmp)
        binary = build(base)
        subprocess.run([str(binary), "-test.run", "^TestSchedule(dOverwrite|LowerLimit)$"],
                       env=env, cwd=REPO, check=True)
        for policy in ("stock", "candidate"):
            job = base / policy
            job.mkdir()
            settings = dict(env, QV_SCHEDULE_POLICY=policy, QV_CLOCK_JOB=str(job), QV_CLOCK_INPUT=QUARTER,
                            QV_PROFILE_INPUT=str(panels), QV_CLOCK_BATCH="512")
            subprocess.run([str(binary), "-test.run", "^TestClockStudy$", "-test.timeout", "5m"],
                           env=settings, cwd=REPO, check=True)
            r = json.loads((job / "run.json").read_bytes())
            verify_run(r, case[policy])
            r["Disk"] = disk(job, r)
            db_root = job / "db"
            r["FinalFiles"] = {p.relative_to(db_root).as_posix(): sha(p) for p in sorted(db_root.rglob("*"))
                               if p.is_file() and p.suffix != ".wal"}
            if policy == "stock" and any(r[k] != archived["Study"][k] for k in ("Steady", "Layout", "Cuts")):
                raise ValueError("stock differs from retained engine receipt")
            proof["runs"][policy] = r
    stock, candidate = proof["runs"]["stock"], proof["runs"]["candidate"]
    if stock["FinalFiles"] != candidate["FinalFiles"] or stock["Layout"] != candidate["Layout"]:
        raise ValueError("preserving final content or layout prediction failed")
    args.output.write_text(json.dumps(proof, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
