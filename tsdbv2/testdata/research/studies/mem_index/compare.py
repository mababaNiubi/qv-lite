"""Compare the stock and paged memtable indexes on the same 20M-point inputs."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "write_pprof"))
from capture import ENGINE, REPO, sha
from run import allocated

MEM = ENGINE.parent / "memtable"
CASES = ("high-budget", "sparse", "dense", "high", "field")
STOCK_COMMIT = "5f71dcd57ebc8c2a0c0d46ea7c3322329c430b4d"


def replace_once(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"probe anchor changed: {old!r}")
    return text.replace(old, new, 1)


def stock_source(name):
    return subprocess.check_output(["git", "show", f"{STOCK_COMMIT}:tsdbv2/internal/memtable/{name}"],
                                   cwd=REPO, text=True, encoding="utf-8")


def stock_overlay(root):
    files = {}
    for name in ("index.go", "budget.go"):
        path = root / ("stock-" + name)
        path.write_text(stock_source(name), encoding="utf-8")
        files[str(MEM / name)] = str(path)
    return files


def budget_overlay(root):
    budget = stock_source("budget.go")
    budget = replace_once(budget, 'SlotBytes = int64(unsafe.Sizeof(seriesSlot{}))',
                          'SlotBytes = int64(unsafe.Sizeof(seriesSlot{}))\n'
                          'indexPageBytes = int64(unsafe.Sizeof([indexPageSlots]*Buffer{}))')
    budget = replace_once(budget, 'int64(len(m.bufs.sparse))*bufferSparseBytes +', 'm.bufs.pageBytes +')
    path = root / "budget.go"
    path.write_text(budget, encoding="utf-8")
    return path


def index_source(root, ordered):
    original = HERE / "index.go.in"
    if not ordered:
        return original
    code = original.read_text(encoding="utf-8")
    code = replace_once(code, "type memSeries struct {", "type memSeries struct {\n\tlastID uint32\n\tunordered bool")
    code = replace_once(code, "p := x.pages[id/indexPageSlots]", "if x.pages == nil { return nil }\n\tp := x.pages[id/indexPageSlots]")
    code = replace_once(code, "func (x *memSeries) add(b *Buffer) {", """func (x *memSeries) add(b *Buffer) {
	if !x.unordered {
		x.unordered = b.id < x.lastID
		x.lastID = b.id
	}""")
    allocation = "out := make([]*Buffer, 0, len(x.dense)+x.pageRows)"
    code = replace_once(code, "\t" + allocation + "\n", "")
    code = replace_once(code, "\tkeys := make([]uint32, 0, len(x.pages))", "\t" + allocation + """
	if !x.unordered {
		for b := range x.buffers { out = append(out, b) }
		return out
	}
	keys := make([]uint32, 0, len(x.pages))""")
    path = root / "index_ordered.go"
    path.write_text(code, encoding="utf-8")
    subprocess.run(["gofmt", "-w", str(path)], check=True)
    return path


def build(root, env, ordered, production=False):
    original = (HERE.parent / "write_pprof/probe_test.go").read_text(encoding="utf-8")
    original = replace_once(original, 'var writeProfileCases = map[string]writeProfileCase{',
                            'var writeProfileCases = map[string]writeProfileCase{\n'
                            '\t"sparse": {tags: 25_000, writers: 1, batch: 512, budget: 64 << 20},')
    original = replace_once(original, "for id := range cfg.tags {", '''if os.Getenv("QV_WRITE_PROFILE_CASE") == "sparse" {
        const step = 8
        for id := range cfg.tags * step {
            tag := fmt.Sprintf("sensor/%06d", id)
            if _, err := tables[0].PrepareTag(tag); err != nil { t.Fatal(err) }
            if id % step == 0 { input.tags = append(input.tags, tag) }
        }
        if err := tables[0].cat.flushPending(); err != nil { t.Fatal(err) }
        if err := tables[0].Sync(); err != nil { t.Fatal(err) }
    } else { for id := range cfg.tags {''')
    original = replace_once(original, 'input.tags = append(input.tags, fmt.Sprintf("sensor/%06d", id))\n\t}',
                            'input.tags = append(input.tags, fmt.Sprintf("sensor/%06d", id))\n\t}}')
    original = replace_once(original, 'dir := filepath.Join(t.TempDir(), "db")',
                            'dir := filepath.Join(t.TempDir(), "db")\n'
                            'final := os.Getenv("QV_INDEX_STUDY_FINAL_DB")\n'
                            'if final != "" { dir = final }')
    original = replace_once(original, 'if err := closeAll(); err != nil {',
                            'var finalizeNS int64\n'
                            'seq := tables[0].write.seq\n'
                            'if final != "" { finalizeNS = packStudyTable(t, tables[0]) }\n'
                            'if err := closeAll(); err != nil {')
    original = replace_once(original, 'reopened, typed, closeRead :=',
                            'if final != "" { packStudyManifest(t, dir, seq) }\n'
                            'reopened, typed, closeRead :=')
    original = replace_once(original, "defer closeRead()",
                            "defer closeRead()\n"
                            "if final != \"\" { verifyStudyFinal(t, reopened[0], input, job, finalizeNS) }")
    probe = root / "probe_test.go"
    probe.write_text(original, encoding="utf-8")
    common = {
        str(ENGINE / "large_write_http_profile_test.go"): str(probe),
        str(ENGINE / "memtable_index_final_test.go"): str(HERE / "final_test.go.in"),
        str(ENGINE / "memtable_index_budget_test.go"): str(HERE / "budget_test.go.in"),
        str(ENGINE / "memtable_index_read_control_test.go"): str(HERE / "read_control_test.go.in"),
    }
    variants = {}
    candidate = "production" if production else "pages"
    for version in ("base", candidate):
        files = dict(common)
        if version == "base":
            files.update(stock_overlay(root))
        elif not production:
            files.update({
                str(MEM / "index.go"): str(index_source(root, ordered)),
                str(MEM / "budget.go"): str(budget_overlay(root)),
                str(MEM / "index_study_test.go"): str(HERE / "index_test.go.in"),
            })
        overlay = root / (version + ".json")
        overlay.write_text(json.dumps({"Replace": files}), encoding="utf-8")
        exe = root / (version + ".test.exe")
        print("building", version, flush=True)
        subprocess.run(["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
                        "-c", "-o", str(exe), "./tsdbv2/internal/engine"], cwd=REPO, env=env, check=True)
        variants[version] = exe, overlay
    return variants


def measure_disk(path):
    totals = dict(logical=0, allocated=0, wal=0, wal_allocated=0, files={})
    for f in sorted(path.rglob("*")):
        if not f.is_file():
            continue
        size = f.stat().st_size
        size_alloc = allocated(f, size)
        if f.suffix == ".wal":
            totals["wal"] += size
            totals["wal_allocated"] += size_alloc
        elif f.suffix == ".qvp" or f.name in ("SERIES", "MANIFEST"):
            totals["logical"] += size
            totals["allocated"] += size_alloc
            totals["files"][str(f.relative_to(path))] = size
        else:
            raise ValueError(f"unaccounted file after final compaction: {f}")
    if sum(f.endswith(".qvp") for f in totals["files"]) != 1:
        raise ValueError("final manifest's one extent should use one QVP file")
    return totals


def run_case(root, env, case, version, exe, round_no, field, final, readers=None):
    job = root / f"{case}-{round_no}-{version}"
    job.mkdir()
    with tempfile.TemporaryDirectory(prefix="qv-index-final-") as tmp:
        db = Path(tmp) / "db"
        settings = dict(env, QV_WRITE_PROFILE_CASE=case, QV_WRITE_PROFILE_JOB=str(job),
                        QV_WRITE_PROFILE_PANEL=str(field) if field else "",
                        QV_INDEX_STUDY_FINAL_DB=str(db) if final else "")
        print("running", case, round_no, version, flush=True)
        subprocess.run([str(exe), "-test.run=^TestLargeWriteHTTPProfile$", "-test.v", "-test.timeout=10m"],
                       cwd=ENGINE, env=settings, check=True)
        r = json.loads((job / "result.json").read_bytes())
        assert r["Points"] == 20_000_000
        if final:
            r["final"] = json.loads((job / "final.json").read_bytes())
            assert r["final"]["Checked"] == r["Points"]
            r["final"]["disk"] = measure_disk(db)
        if readers:
            r["same_archive_reads"] = compare_archive_reads(readers, env, job, db, case)
            r["active_reads"] = compare_active_reads(readers, env, job, case)
        return dict(case=case, version=version, pair=round_no, **r)


def micro(root, env, ordered):
    budget = budget_overlay(root)
    index = index_source(root, ordered)
    shapes = [("base", None), ("pages8", index)]
    if not ordered:
        small = root / "index4.go"
        small.write_text(replace_once(index.read_text(encoding="utf-8"), "const indexPageSlots = 8",
                                      "const indexPageSlots = 4"), encoding="utf-8")
        shapes.insert(1, ("pages4", small))
    variants = {}
    for kind, source in shapes:
        files = {str(MEM / "index_study_bench_test.go"): str(HERE / "lookup_bench_test.go.in")}
        if source:
            files.update({str(MEM / "index.go"): str(source), str(MEM / "budget.go"): str(budget)})
        else:
            files.update(stock_overlay(root))
        overlay = root / (kind + ".json")
        overlay.write_text(json.dumps({"Replace": files}), encoding="utf-8")
        exe = root / (kind + ".test.exe")
        subprocess.run(["go", "test", "-buildvcs=false", "-p=2", "-vet=off", "-overlay", str(overlay),
                        "-c", "-o", str(exe), "./tsdbv2/internal/memtable"], cwd=REPO, env=env, check=True)
        variants[kind] = exe
    reports = {}
    order = list(variants)
    for kind in order + order[::-1]:
        proc = subprocess.check_output([str(variants[kind]), "-test.run=^$", "-test.bench=^BenchmarkIndexStudy$",
                                        "-test.benchtime=220ms", "-test.benchmem"], cwd=MEM, env=env, text=True)
        print(kind, proc, flush=True)
        rows = reports.setdefault(kind, {})
        for line in proc.splitlines():
            if line.startswith("BenchmarkIndexStudy/"):
                cols = line.split()
                rows.setdefault(cols[0], []).append(dict(ns=float(cols[2]), bytes=int(cols[4]), allocs=int(cols[6])))
    (root / "micro.json").write_text(json.dumps(reports, indent=2) + "\n", encoding="utf-8")


def compare_archive_reads(variants, env, job, db, case):
    archive, = db.rglob("*.qvp")
    digest = sha(archive)
    reports = compare_reads(variants, env, job, case, db)
    if sha(archive) != digest:
        raise ValueError("read controls changed the reference archive")
    return dict(archive_sha256=digest, results=reports)


def compare_active_reads(variants, env, job, case):
    with tempfile.TemporaryDirectory(prefix="qv-index-active-reads-") as temp:
        return compare_reads(variants, env, job, case, Path(temp), active=True)


def compare_reads(variants, env, job, case, db, active=False):
    reports = []
    order = tuple(variants)
    for i, version in enumerate(order + order[::-1], 1):
        prefix = "active" if active else "read"
        dest = job / f"{prefix}-{i}-{version}"
        dest.mkdir()
        settings = dict(env, QV_INDEX_STUDY_READ_DB=str(db / str(i) if active else db), QV_WRITE_PROFILE_JOB=str(dest),
                        QV_INDEX_STUDY_READ_SEED="", QV_INDEX_STUDY_READ_CASE=case,
                        QV_INDEX_STUDY_READ_LATEST="1000", QV_INDEX_STUDY_READ_ACTIVE="1" if active else "")
        subprocess.run([str(variants[version][0]), "-test.run=^TestIndexStudyReadControl$", "-test.timeout=3m"],
                       cwd=ENGINE, env=settings, check=True)
        result = json.loads((dest / "read-control.json").read_bytes())
        reports.append(dict(version=version, pair=(i + 1) // 2, **result))
    return reports


def read_control(root, env, ordered, latest_count):
    variants = build(root, env, ordered)
    reports = []
    with tempfile.TemporaryDirectory(prefix="qv-index-read-control-") as temp:
        db = Path(temp) / "db"
        flags = ["-test.run=^TestIndexStudyReadControl$", "-test.timeout=3m"]
        settings = dict(env, QV_INDEX_STUDY_READ_DB=str(db), QV_INDEX_STUDY_READ_SEED="1")
        subprocess.run([str(variants["base"][0]), *flags], cwd=ENGINE, env=settings, check=True)
        archive, = db.rglob("*.qvp")
        digest = sha(archive)
        for i, version in enumerate(("base", "pages", "pages", "base"), 1):
            job = root / f"{i}-{version}"
            job.mkdir()
            settings = dict(env, QV_INDEX_STUDY_READ_DB=str(db), QV_WRITE_PROFILE_JOB=str(job),
                            QV_INDEX_STUDY_READ_SEED="", QV_INDEX_STUDY_READ_LATEST=str(latest_count))
            subprocess.run([str(variants[version][0]), *flags], cwd=ENGINE, env=settings, check=True)
            result = json.loads((job / "read-control.json").read_bytes())
            reports.append(dict(version=version, pair=(i + 1) // 2, **result))
        if sha(archive) != digest:
            raise ValueError("the reference archive changed during the read controls")
    summary = dict(points=2_000_000, latest_count=latest_count, archive_sha256=digest, results=reports)
    (root / "read-control.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out", type=Path)
    ap.add_argument("--cases", choices=CASES, nargs="+", default=CASES)
    ap.add_argument("--panel", type=Path)
    ap.add_argument("--ordered", action="store_true")
    ap.add_argument("--production", action="store_true", help="compare the pinned stock index to the installed V2 index")
    ap.add_argument("--candidate-only", action="store_true")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--micro", action="store_true")
    mode.add_argument("--read-control", action="store_true")
    mode.add_argument("--active-control", action="store_true", help="repeat warmed low-cardinality and sparse in-memory reads")
    ap.add_argument("--latest-count", type=int, default=1000)
    args = ap.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, GOMAXPROCS="4", GOGC="100", GOMEMLIMIT="off", GOWORK="off",
               QV_WRITE_PROFILE_TIMING_ONLY="1")
    if args.micro:
        micro(out, env, args.ordered)
        return
    if args.read_control:
        read_control(out, env, args.ordered, args.latest_count)
        return
    if args.active_control:
        variants = build(out, env, ordered=False, production=True)
        env["QV_INDEX_STUDY_READ_WARM"] = "1"
        results = {}
        for case in ("dense", "sparse"):
            job = out / case
            job.mkdir()
            results[case] = compare_active_reads(variants, env, job, case)
        (out / "active-control.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
        return
    field = None
    if "field" in args.cases:
        if args.panel is None:
            ap.error("--panel is the existing field-20m.bin from the write_pprof capture")
        field = args.panel.resolve()
        if sha(field) != "5aa9a8c11c7a30bb8cb74df92fd4bf10a3d3942497d1d50af5c5e501fe9a3103":
            raise ValueError("field panel does not match the profiled input")
    candidate = "production" if args.production else "pages"
    variants = build(out, env, args.ordered, args.production)
    exe, overlay = variants[candidate]
    subprocess.run(["go", "test", "-buildvcs=false", "-p=2", "-vet=off", "-count=1", "-overlay", str(overlay),
                    "./tsdbv2/internal/memtable"], cwd=REPO, env=env, check=True)
    subprocess.run([str(exe), "-test.run=^Test(IndexStudyMinimumWriteBudget|WriteBufferBudget.*|CrashAtEveryCommitStep|Expire.*)$",
                    "-test.timeout=5m"],
                   cwd=ENGINE, env=env, check=True)
    report = {"base_commit": STOCK_COMMIT,
              "go": subprocess.check_output(["go", "version"], cwd=REPO, text=True).strip(),
              "gomaxprocs": 4, "ordered": args.ordered or args.production, "results": []}
    for case in args.cases:
        if args.candidate_only:
            passes = ((1, candidate, False),)
        elif case == "high-budget":
            # Keep the final-compaction and verification outside the timing-only pair.
            passes = ((1, "base", False), (1, candidate, False), (2, candidate, True), (2, "base", True))
        elif args.production and case in ("dense", "sparse"):
            order = ("base", candidate) if case == "dense" else (candidate, "base")
            passes = tuple((1, v, True) for v in order)
        elif case in ("sparse", "high"):
            passes = ((1, candidate, False), (1, "base", False))
        else:
            passes = ((1, "base", False), (1, candidate, False))
        for no, version, final in passes:
            readers = variants if args.production and final and version == candidate and case in ("dense", "sparse") else None
            result = run_case(out, env, case, version, variants[version][0], no, field, final, readers)
            report["results"].append(result)
            (out / "results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
