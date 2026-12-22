"""Compare continuous Write calls and WriteBatch on the same V2 fixtures."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

from capture import ENGINE, HERE, REPO, POINTS, pprof

sys.path.insert(0, str(HERE.parent / "mem_index"))
from compare import replace_once, stock_overlay

MATRIX = (
    ("dense", "production", 512),
    ("dense", "production", 1),
    ("high-budget", "production", 1),
    ("high-budget", "base", 1),
    ("high-budget", "production", 512),
    ("shared", "production", 512),
    ("shared", "production", 1),
)


def observing_overlay(out):
    # Only the observing overlay touches the write worker.
    source = (ENGINE / "write.go").read_text(encoding="utf-8")
    source = replace_once(source, "type tableWrite struct {", "type tableWrite struct {\n\tprobeBlocks, probeFrames uint64")
    source = replace_once(source, "\tm.BeginBlock()", "\tm.BeginBlock()\n\tdb.write.probeBlocks++\n\tdb.write.probeFrames += uint64(len(blk.frameEnds))")
    write = out / "observed_write.go"
    write.write_text(source, encoding="utf-8")
    probe = (HERE / "probe_test.go").read_text(encoding="utf-8")
    anchor = '\topts := Options{Sync: Synced, FlushInterval: -1, WriteBufferBytes: cfg.budget, MaxParts: cfg.maxParts}'
    probe = replace_once(probe, anchor,
                         '\tif os.Getenv("QV_SINGLE_WRITE") != "" { cfg.batch = 1 }\n' + anchor)
    probe = replace_once(probe, 'if len(batch) == cfg.batch {\n\t\t\t\tif err := db.WriteBatch(batch); err != nil {\n\t\t\t\t\treturn err\n\t\t\t\t}',
                         '''if len(batch) == cfg.batch {
				var err error
				if cfg.batch == 1 {
					p := batch[0]
					err = db.Write(p.Tag, p.Timestamp, p.Value)
				} else {
					err = db.WriteBatch(batch)
				}
				if err != nil { return err }''')
    probe = replace_once(probe, 'if len(batch) == width {\n\t\t\t\tif err := db.WriteBatch(batch); err != nil {\n\t\t\t\t\treturn err\n\t\t\t\t}',
                         '''if len(batch) == width {
				var err error
				if width == 1 {
					p := batch[0]
					err = db.Write(p.Tag, p.Timestamp, p.Value)
				} else {
					err = db.WriteBatch(batch)
				}
				if err != nil { return err }''')
    probe = replace_once(probe, "type writeProfileTable struct {",
                         "type writeProfileTable struct {\n\tAPICalls, IngestBlocks, WALFrames uint64")
    probe = replace_once(probe, "type writeProfileResult struct {",
                         "type writeProfileResult struct {\n\tPublishNS int64")
    probe = replace_once(probe, "feed := time.Now()",
                         '''feed := time.Now()
	if err == nil {
		err = runWriteProfilePhase(tables, (*DB).waitIngest)
	}
	published := time.Now()''')
    probe = replace_once(probe, "FlushNS: flush.Sub(feed).Nanoseconds()",
                         "PublishNS: published.Sub(feed).Nanoseconds(), FlushNS: flush.Sub(published).Nanoseconds()")
    probe = replace_once(probe, "result.Tables = append(result.Tables, s)",
                         """s.APICalls, s.IngestBlocks, s.WALFrames = db.ingest.seq, db.write.probeBlocks, db.write.probeFrames
		result.Tables = append(result.Tables, s)""")
    measured = out / "observed_probe_test.go"
    measured.write_text(probe, encoding="utf-8")
    return {str(ENGINE / "single_write_probe_test.go"): str(measured), str(ENGINE / "write.go"): str(write)}


def build(out, env):
    common = observing_overlay(out)
    variants = {}
    for version in ("base", "production"):
        files = dict(common)
        if version == "base":
            files.update(stock_overlay(out))
        overlay = out / (version + ".json")
        overlay.write_text(json.dumps({"Replace": files}), encoding="utf-8")
        exe = out / (version + ".test.exe")
        print("building", version, flush=True)
        subprocess.run(["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
                        "-c", "-o", str(exe), "./tsdbv2/internal/engine"], cwd=REPO, env=env, check=True)
        variants[version] = exe
    return variants


def run(out, env, exe, case, version, width, profile=False):
    suffix = "-profile" if profile else ""
    job = out / f"{case}-{version}-{width}{suffix}"
    job.mkdir()
    settings = dict(env, QV_WRITE_PROFILE_CASE=case, QV_WRITE_PROFILE_JOB=str(job),
                    QV_WRITE_PROFILE_TIMING_ONLY="" if profile else "1",
                    QV_SINGLE_WRITE="1" if width == 1 else "")
    print("running", case, version, width, suffix, flush=True)
    subprocess.run([str(exe), "-test.run=^TestLargeWriteHTTPProfile$", "-test.v", "-test.timeout=10m"],
                   cwd=ENGINE, env=settings, check=True)
    result = json.loads((job / "result.json").read_bytes())
    assert result["Points"] == POINTS and result["Batch"] == width and result["Checks"] > 0
    if width == 1:
        assert sum(t["APICalls"] for t in result["Tables"]) == POINTS
    if profile:
        pprof(exe, job, "cpu-cum.txt", "-top", "-cum", "-nodecount=50", "-unit=ms")
        pprof(exe, job, "block-cum.txt", "-top", "-cum", "-nodecount=32", "-unit=ms", profile="block")
    return dict(case=case, version=version, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--profile", choices=("dense", "high-budget", "shared"))
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True)
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off", GOGC="100", GOMEMLIMIT="off")
    variants = build(out, env)
    report = {
        "head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
        "go": subprocess.check_output(["go", "version"], cwd=REPO, text=True).strip(),
        "gomaxprocs": 4, "results": [],
    }
    receipt = out / "single-results.json"
    for case, version, width in MATRIX:
        report["results"].append(run(out, env, variants[version], case, version, width))
        receipt.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if args.profile:
        report["profile"] = run(out, env, variants["production"], args.profile, "production", 1, profile=True)
        receipt.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
