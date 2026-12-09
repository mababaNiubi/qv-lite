"""Validate numeric merge buffer reuse against the preceding V2 implementation."""
import argparse
import json
import os
from pathlib import Path
import subprocess

from single_write import ENGINE, HERE, REPO, observing_overlay, run
from capture import sha
from compare import compare_archive_reads, measure_disk, replace_once

BASE = "93273e5"
CASE = "high-budget"
MEM_INDEX = HERE.parent / "mem_index"
CHANGED_PRODUCTION = (
    "engine/merge_cursor.go",
    "engine/part_reader.go",
)
ADDED_PRODUCTION = ("columncodec/dense_decode.go", "qvp/merge_reader.go")


def working_set_probe():
    prior = (HERE.parent / "sealed_pairs/study_windows_test.go").read_text(encoding="utf-8")
    peak = prior[prior.index("func peakWorkingSet("):prior.index("func TestSealedPairStudy(")]
    return 'var processMemoryInfo = syscall.NewLazyDLL("kernel32.dll").NewProc("K32GetProcessMemoryInfo")\n\n' + peak


def build(out, env):
    common = observing_overlay(out)
    probe = Path(common[str(ENGINE / "single_write_probe_test.go")])
    text = probe.read_text(encoding="utf-8")
    text = replace_once(text, "import (", 'import (\n\t"syscall"\n\t"unsafe"')
    text = replace_once(text, "type writeProfileResult struct {",
                        "type writeProfileResult struct {\n\tPeakBeforeBytes, PeakDrainBytes uint64")
    text = replace_once(text, "runtime.ReadMemStats(&before)",
                        "runtime.ReadMemStats(&before)\n\tpeakBefore := peakWorkingSet(t)")
    text = replace_once(text, "runtime.ReadMemStats(&after)",
                        "runtime.ReadMemStats(&after)\n\tpeakDrain := peakWorkingSet(t)")
    text = replace_once(text, "result := writeProfileResult{",
                        "result := writeProfileResult{PeakBeforeBytes: peakBefore, PeakDrainBytes: peakDrain,")
    text = replace_once(text, 'dir := filepath.Join(t.TempDir(), "db")',
                        'final := os.Getenv("QV_MERGE_FINAL_DB")\n\t'
                        'dir := final\n\tif dir == "" { dir = filepath.Join(t.TempDir(), "db") }')
    text = replace_once(text, "if err := closeAll(); err != nil {",
                        'var finalizeNS int64\n\tseq := tables[0].write.seq\n\t'
                        'if final != "" { finalizeNS = packStudyTable(t, tables[0]) }\n\t'
                        "if err := closeAll(); err != nil {")
    text = replace_once(text, "reopened, typed, closeRead :=",
                        'if final != "" { packStudyManifest(t, dir, seq) }\n\t'
                        "reopened, typed, closeRead :=")
    text = replace_once(text, "defer closeRead()", 'defer closeRead()\n\t'
                        'if final != "" { verifyStudyFinal(t, reopened[0], input, job, finalizeNS) }')
    probe.write_text(text + "\n" + working_set_probe(), encoding="utf-8")

    read_control = out / "read_control_test.go"
    text = (MEM_INDEX / "read_control_test.go.in").read_text(encoding="utf-8")
    text = replace_once(text, "switch shape {", 'switch shape {\n\tcase "high-budget":\n\t\tseriesCount = 250_000')
    text = replace_once(text, "long := timeStudyReads(t, db, longCount, span, func(i int) (int, error) {",
                        'mode := os.Getenv("QV_MERGE_RANGE_MODE")\n\t'
                        'if mode == "steady" { longCount = 100_000 }\n\t'
                        "longQuery := func(i int) (int, error) {\n\t\ti %= 256")
    text = replace_once(text, '\t})\n\tresult, err := json.MarshalIndent(struct{ Four, Latest, Long studyReads }{four, latest, long}, "", "  ")',
                        '''\t}
	long := timeStudyReads(t, db, longCount, span, longQuery)
	var resetRanges []studyReads
	if mode == "reset" {
		for range 16 {
			resetRanges = append(resetRanges, timeStudyReads(t, db, longCount, span, longQuery))
		}
	}
	result, err := json.MarshalIndent(struct {
		Four, Latest, Long studyReads
		ResetRanges []studyReads `json:",omitempty"`
	}{four, latest, long, resetRanges}, "", "  ")''')
    read_control.write_text(text, encoding="utf-8")
    common.update({
        str(ENGINE / "merge_buffer_final_test.go"): str(MEM_INDEX / "final_test.go.in"),
        str(ENGINE / "merge_buffer_read_test.go"): str(read_control),
    })
    base_sources = {str(ENGINE.parent / name): "" for name in ADDED_PRODUCTION}
    for name in CHANGED_PRODUCTION:
        path = out / ("base_" + Path(name).name)
        path.write_bytes(subprocess.check_output(["git", "show", f"{BASE}:tsdbv2/internal/{name}"], cwd=REPO))
        base_sources[str(ENGINE.parent / name)] = str(path)
    variants = {}
    for version, sources in (("base", base_sources), ("reuse", {})):
        overlay = out / f"{version}.json"
        overlay.write_text(json.dumps({"Replace": common | sources}), encoding="utf-8")
        exe = out / f"{version}.test.exe"
        subprocess.run(["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
                        "-c", "-o", str(exe), "./tsdbv2/internal/engine"], cwd=REPO, env=env, check=True)
        variants[version] = exe, overlay
    return variants


def compare_queries(out, variants, env, db, mode="single"):
    folders = {"single": "same-archive", "steady": "same-archive-repeated-range", "reset": "same-archive-reset-range"}
    read_folder = out / folders[mode]
    read_folder.mkdir()
    settings = dict(env, QV_MERGE_RANGE_MODE=mode)
    return compare_archive_reads(variants, settings, read_folder, db, CASE)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    if os.name != "nt":
        parser.error("the peak working set probe requires Windows")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off", GOGC="100", GOMEMLIMIT="off")
    variants = build(out, env)
    report = {"base_commit": BASE, "case": CASE, "gomaxprocs": 4,
              "go": subprocess.check_output(["go", "version"], cwd=REPO, text=True).strip(),
              "write_runs": [], "same_archive_reads": None}
    receipt = out / "merge-buffer-results.json"
    final_dbs = {}
    for pair, versions in ((1, ("base", "reuse")), (2, ("reuse", "base"))):
        folder = out / f"pair-{pair}"
        folder.mkdir()
        for version in versions:
            job = folder / f"{CASE}-{version}-1"
            db = job / "db"
            settings = dict(env, QV_MERGE_FINAL_DB=str(db) if pair == 2 else "")
            row = run(folder, settings, variants[version][0], CASE, version, 1)
            row["pair"] = pair
            if pair == 2:
                row["final"] = json.loads((job / "final.json").read_bytes())
                assert row["final"]["Checked"] == row["Points"]
                row["final"]["disk"] = measure_disk(db)
                row["final"]["qvp_sha256"] = sha(next(db.rglob("*.qvp")))
                final_dbs[version] = db
            report["write_runs"].append(row)
            receipt.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    report["same_archive_reads"] = compare_queries(out, variants, env, final_dbs["reuse"])
    report["same_archive_repeated_range"] = compare_queries(out, variants, env, final_dbs["reuse"], mode="steady")
    report["same_archive_reset_range"] = compare_queries(out, variants, env, final_dbs["reuse"], mode="reset")
    receipt.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
