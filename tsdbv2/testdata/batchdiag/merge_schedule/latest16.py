"""Compare full merges and merges of the newest 16 parts in the current V2."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "write_pprof"))
from single_write import ENGINE, REPO, observing_overlay, run
from capture import sha
from compare import measure_disk, replace_once

CASE = "high-budget"


def build(out, env):
    files = observing_overlay(out)
    probe = Path(files[str(ENGINE / "single_write_probe_test.go")])
    text = probe.read_text(encoding="utf-8")
    text = replace_once(
        text, 'dir := filepath.Join(t.TempDir(), "db")',
        'dir := filepath.Join(job, "db")\n\tpartialStudyEnabled = os.Getenv("QV_STUDY_LATEST16") == "1"\n\t'
        'partialStudyActive = &partialStudyRun{Flushes: make([]partialStudyExtent, 0, 40)}',
    )
    text = replace_once(text, "if err := closeAll(); err != nil {",
                        "finishPartialWrite(t, tables[0], job)\n\tif err := closeAll(); err != nil {")
    probe.write_text(text, encoding="utf-8")

    merge = (ENGINE / "merge.go").read_text(encoding="utf-8")
    merge = replace_once(merge, "merged, written, err := db.mergeParts",
                         "parts = latest16StudyInputs(parts, db.opts.MaxParts)\n\tmerged, written, err := db.mergeParts")
    merge = replace_once(merge, "db.addStat(func(s *Stats) { s.Merges++; s.MergeBytes += written })",
                         "observePartialMerge(parts, merged)\n\tdb.addStat(func(s *Stats) { s.Merges++; s.MergeBytes += written })")
    flush = (ENGINE / "flush_rows.go").read_text(encoding="utf-8")
    flush = replace_once(flush, "\treturn parts, nil", "\tobservePartialFlush(parts)\n\treturn parts, nil")
    for name, source in (("merge.go", merge), ("flush_rows.go", flush)):
        path = out / name
        path.write_text(source, encoding="utf-8")
        files[str(ENGINE / name)] = str(path)
    files.update({
        str(ENGINE / "latest16_study_test.go"): str(HERE / "latest16_test.go.in"),
        str(ENGINE / "latest16_final_helpers_test.go"): str(HERE.parent / "mem_index/final_test.go.in"),
    })
    overlay = out / "overlay.json"
    overlay.write_text(json.dumps({"Replace": files}), encoding="utf-8")
    exe = out / ("latest16.test.exe" if os.name == "nt" else "latest16.test")
    subprocess.run(["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
                    "-c", "-o", str(exe), "./tsdbv2/internal/engine"], cwd=REPO, env=env, check=True)
    return exe


def run_test(exe, env, name, job=None):
    settings = dict(env, QV_PARTIAL_JOB=str(job) if job else "")
    subprocess.run([str(exe), f"-test.run=^{name}$", "-test.v", "-test.timeout=5m"],
                   cwd=ENGINE, env=settings, check=True)


def measure_online(job, result):
    online = json.loads((job / "online.json").read_bytes())
    assert len(result["Tables"]) == 1
    flushes, merges = online["Flushes"], online["Merges"]
    assert sum(p["Rows"] for p in flushes) == result["Points"]
    assert len(flushes) == result["Tables"][0]["PartsWritten"]
    assert len(merges) == result["Tables"][0]["Merges"]
    live, previous_outputs = {}, set()
    old_rows = repeated_rows = 0
    pending = iter(merges)
    event = next(pending, None)
    for new in flushes:
        live[new["ID"]] = new
        if not event or event["Inputs"][0] != new:
            continue
        inputs, output = event["Inputs"], event["Output"]
        width = len(live) if result["version"] == "full" else 16
        assert len(live) == 33
        assert inputs == sorted(live.values(), key=lambda p: -p["ID"])[:width]
        assert output["Rows"] == sum(p["Rows"] for p in inputs)  # no dedup/expiry in this fixture
        old_rows += output["Rows"] - new["Rows"]
        repeated_rows += sum(p["Rows"] for p in inputs if p["ID"] in previous_outputs)
        for p in inputs:
            del live[p["ID"]]
        live[output["ID"]] = output
        previous_outputs.add(output["ID"])
        event = next(pending, None)
    assert event is None and len(live) == online["ActiveParts"]
    assert sum(p["Bytes"] for p in live.values()) == online["LiveArchive"]
    return dict(online, OldRows=old_rows, OldRowsPerMillion=old_rows * 1_000_000 / result["Points"],
                PreviousOutputRows=repeated_rows)


def project_rounds():
    # 模型每次满表按现有阈值和构造序列数算，跨相同刷出次数比较。
    rows = ((32 << 20) - 96 * 250_000) // 16
    checkpoints = (33, 34, 48, 63, 65, 78, 93, 108, 153, 183)
    states = {name: {"parts": [], "old": 0, "events": []} for name in ("full", "latest16")}
    comparison = []
    for n in range(1, checkpoints[-1]+1):
        for name, state in states.items():
            parts = state["parts"]
            parts.append((rows, False))
            if len(parts) > 32:
                width = len(parts) if name == "full" else 16
                inputs = parts[-width:]
                total = sum(size for size, _ in inputs)
                state["old"] += total - rows
                state["events"].append({
                    "flush": n, "old_rows": total - rows, "output_rows": total,
                    "previous_output_rows": sum(size for size, merged in inputs if merged),
                })
                parts[-width:] = [(total, True)]
        if n in checkpoints:
            comparison.append({"flushes": n, "new_rows": n*rows, **{
                name: {"old_rows": s["old"], "merges": len(s["events"]), "active_parts": len(s["parts"])}
                for name, s in states.items()
            }})
    return {"rows_per_flush": rows, "comparison": comparison, "events": {k: s["events"] for k, s in states.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True)
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off", GOGC="100", GOMEMLIMIT="off")
    exe = build(out, env)
    run_test(exe, env, "TestLatest16StudyLateOverwrite")
    report = {
        "head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
        "go": subprocess.check_output(["go", "version"], cwd=REPO, text=True).strip(),
        "gomaxprocs": 4, "model": project_rounds(), "runs": [],
    }
    receipt = out / "latest16-results.json"
    paths = []
    for pair, order in ((1, ("full", "latest16")), (2, ("latest16", "full"))):
        folder = out / f"pair-{pair}"
        folder.mkdir()
        for name in order:
            settings = dict(env, QV_STUDY_LATEST16="1" if name == "latest16" else "")
            row = run(folder, settings, exe, CASE, name, 1)
            job = folder / f"{CASE}-{name}-1"
            row.update(pair=pair, online=measure_online(job, row))
            report["runs"].append(row)
            paths.append(job)
            receipt.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for job, row in zip(paths, report["runs"]):
        run_test(exe, env, "TestLatest16StudyRead", job)
        row["reads"] = json.loads((job / "reads.json").read_bytes())
        if row["pair"] == 2:
            run_test(exe, env, "TestLatest16StudyFinal", job)
            final = json.loads((job / "final.json").read_bytes())
            assert final["Checked"] == row["Points"]
            db = job / "db"
            row["final"] = {**final, "disk": measure_disk(db), "qvp_sha256": sha(next(db.rglob("*.qvp")))}
        receipt.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
