"""Run the V2 write matrix at 20M points with CPU, allocation and memory capture.

Each case is one fresh process and one fresh database. The probe is the same
one write_pprof uses, extended with the OS peak working set and the live heap
at the end of the drain, so throughput, process CPU and memory come from the
same run.
"""
import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
ENGINE = REPO / "tsdbv2/internal/engine"
PROFILES = HERE.parent / "write_pprof"
POINTS = 20_000_000
CASES = ("dense", "dense-small", "dense-late", "high", "high-no-merge", "high-large",
         "high-budget", "high-writers", "shared", "field")
DEFAULT_SOURCE = REPO / "bin/audit/v2spike/_field-series-20261207/sources/electricity.csv"
sys.path.insert(0, str(PROFILES))
from capture import pprof, prepare_panel, sha  # noqa: E402
from single_write import observing_overlay  # noqa: E402
from compare import replace_once  # noqa: E402

# Reuse the 20M field panel built for the 139d581 matrix when present: the
# driver may not be able to create nested temporary directories under the
# output tree, and rebuilding it would parse the same CSV again.
PANEL_CACHE = REPO / "bin/audit/write-pprof-20m-139d581"


def ensure_panel(out, source):
    target = out / "field-20m.bin"
    if target.exists():
        return prepare_panel(source, out)
    cached = PANEL_CACHE / "field-20m.bin"
    receipt = PANEL_CACHE / "field-input.json"
    if cached.is_file() and receipt.is_file():
        meta = json.loads(receipt.read_bytes())
        if meta.get("rows") == POINTS and sha(cached) == meta["panel_sha256"]:
            shutil.copyfile(cached, target)
            (out / "field-input.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
            return target
    return prepare_panel(source, out)


PEAK = '''
var processMemoryInfo = syscall.NewLazyDLL("kernel32.dll").NewProc("K32GetProcessMemoryInfo")

// PeakWorkingSetSize is the OS high-water mark up to this call.
func peakWorkingSet(t *testing.T) uint64 {
\tt.Helper()
\tvar info struct {
\t\tSize, Faults     uint32
\t\tPeak, Current    uintptr
\t\tQuotaAndPagefile [6]uintptr
\t}
\tinfo.Size = uint32(unsafe.Sizeof(info))
\th, err := syscall.GetCurrentProcess()
\tif err != nil {
\t\tt.Fatal(err)
\t}
\tif ok, _, err := processMemoryInfo.Call(uintptr(h), uintptr(unsafe.Pointer(&info)), uintptr(info.Size)); ok == 0 {
\t\tt.Fatal(err)
\t}
\treturn uint64(info.Peak)
}
'''


def instrument(source):
    """Add working-set, heap and per-merge fields to the observing probe."""
    text = replace_once(source, "import (", 'import (\n\t"syscall"\n\t"unsafe"')
    text = replace_once(text, "type writeProfileResult struct {",
                        "type writeProfileResult struct {\n"
                        "\tMergeCalls, MergeInputRows []int64\n"
                        "\tPeakBeforeBytes, PeakDrainBytes    uint64\n"
                        "\tHeapAllocAfter, HeapInuseAfter, SysAfter uint64\n"
                        "\tGCCPUFraction                     float64")
    text = replace_once(text, "runtime.ReadMemStats(&before)",
                        "runtime.ReadMemStats(&before)\n\tpeakBefore := peakWorkingSet(t)")
    text = replace_once(text, "runtime.ReadMemStats(&after)",
                        "runtime.ReadMemStats(&after)\n\tpeakDrain := peakWorkingSet(t)")
    text = replace_once(text, "result := writeProfileResult{",
                        "result := writeProfileResult{PeakBeforeBytes: peakBefore, PeakDrainBytes: peakDrain,\n"
                        "\t\tHeapAllocAfter: after.HeapAlloc, HeapInuseAfter: after.HeapInuse, SysAfter: after.Sys,\n"
                        "\t\tGCCPUFraction: after.GCCPUFraction,")
    text = replace_once(text, "\tfor _, db := range tables {",
                        "\tprobeMergeMu.Lock()\n"
                        "\tresult.MergeCalls = append([]int64(nil), probeMergeNS...)\n"
                        "\tresult.MergeInputRows = append([]int64(nil), probeMergeRows...)\n"
                        "\tprobeMergeMu.Unlock()\n"
                        "\tfor _, db := range tables {")
    return text + "\n" + PEAK


MERGE_IMPORT = '''import (
\t"sync"

\t"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)'''

MERGE_VARS = '''var (
\tprobeMergeMu   sync.Mutex
\tprobeMergeNS   []int64
\tprobeMergeRows []int64
)

'''

REFS = '''
// feedWriteProfileRefs resolves each tag once and writes through the handles,
// so the comparison prices the per-point catalog lookup alone.
func feedWriteProfileRefs(db *DB, tags []string, cfg writeProfileCase, first, end, rounds int) error {
\trefs, err := db.PrepareTags(tags[first:end])
\tif err != nil {
\t\treturn err
\t}
\tbatch := make([]RefPoint, 0, cfg.batch)
\tfor k := range rounds {
\t\tround := k
\t\tif cfg.late && (k%64 == 62 && k+1 < rounds || k%64 == 63) {
\t\t\tround = k ^ 1
\t\t}
\t\tts := writeProfileTime(round)
\t\tfor id := first; id < end; id++ {
\t\t\tbatch = append(batch, RefPoint{refs[id-first], ts, writeProfileValue(id, round)})
\t\t\tif len(batch) == cfg.batch {
\t\t\t\tvar err error
\t\t\t\tif cfg.batch == 1 {
\t\t\t\t\terr = db.WriteRef(batch[0].Ref, batch[0].Timestamp, batch[0].Value)
\t\t\t\t} else {
\t\t\t\t\terr = db.WriteBatchRefs(batch)
\t\t\t\t}
\t\t\t\tif err != nil {
\t\t\t\t\treturn err
\t\t\t\t}
\t\t\t\tbatch = batch[:0]
\t\t\t}
\t\t}
\t}
\treturn db.WriteBatchRefs(batch)
}
'''


def instrument_merge(source):
    """Record wall time and input rows of every online merge, for the probe."""
    text = replace_once(source, 'import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"', MERGE_IMPORT)
    text = replace_once(text, "// Parts are stacked sorted runs.", MERGE_VARS + "// Parts are stacked sorted runs.")
    text = replace_once(text, "\tmerged, written, err := db.mergeParts(pid, parts, snap.expireBefore)",
                        "\tprobeRows := int64(0)\n"
                        "\tfor _, p := range parts {\n\t\tprobeRows += int64(p.rows)\n\t}\n"
                        "\tprobeStart := monotonicNanos()\n"
                        "\tmerged, written, err := db.mergeParts(pid, parts, snap.expireBefore)\n"
                        "\tprobeMergeMu.Lock()\n"
                        "\tprobeMergeNS = append(probeMergeNS, monotonicNanos()-probeStart)\n"
                        "\tprobeMergeRows = append(probeMergeRows, probeRows)\n"
                        "\tprobeMergeMu.Unlock()")
    return text


def build(out, env, points, memtable, handles, zstd_fast):
    common = observing_overlay(out)
    observed = Path(common[str(ENGINE / "single_write_probe_test.go")]).read_text(encoding="utf-8")
    observed = instrument(observed)
    if points != POINTS:
        observed = replace_once(observed, "const writeProfileRows = 20_000_000", f"const writeProfileRows = {points:_}")
    if points > POINTS:
        # The diagnostic control has to stay merge-free for longer runs, or it
        # stops being a control.
        observed = replace_once(observed, "maxParts: 64", "maxParts: 1_000_000")
    if memtable:
        observed = replace_once(observed,
                                "\topts := Options{Sync: Synced, FlushInterval: -1, WriteBufferBytes: cfg.budget, MaxParts: cfg.maxParts}",
                                f"\topts := Options{{Sync: Synced, FlushInterval: -1, WriteBufferBytes: cfg.budget, MaxParts: cfg.maxParts, MemtableBytes: {memtable}}}")
    if handles:
        observed = replace_once(observed, "results <- feedWriteProfileFloat(tables[table], input.tags, cfg, first, end, rounds)",
                                "results <- feedWriteProfileRefs(tables[table], input.tags, cfg, first, end, rounds)")
        observed += REFS
    probe = out / "matrix_probe_test.go"
    probe.write_text(observed, encoding="utf-8")
    merge = out / "observed_merge.go"
    merge.write_text(instrument_merge((ENGINE / "merge.go").read_text(encoding="utf-8")), encoding="utf-8")
    files = {k: v for k, v in common.items() if k.endswith("write.go")}
    files[str(ENGINE / "large_write_http_profile_test.go")] = str(probe)
    files[str(ENGINE / "merge.go")] = str(merge)
    if zstd_fast:
        source = (ENGINE / "part_store.go").read_text(encoding="utf-8")
        fast = out / "observed_part_store.go"
        fast.write_text(replace_once(source, "zstd.SpeedDefault", "zstd.SpeedFastest"), encoding="utf-8")
        files[str(ENGINE / "part_store.go")] = str(fast)
    overlay = out / "overlay.json"
    overlay.write_text(json.dumps({"Replace": files}), encoding="utf-8")
    exe = out / "matrix.test.exe"
    subprocess.run(["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(overlay),
                    "-c", "-o", str(exe), "./tsdbv2/internal/engine"], cwd=REPO, env=env, check=True)
    return exe


def folder(out, case, tag):
    job = out / (case + tag)
    n = 1
    while job.exists():
        n += 1
        job = out / f"{case}{tag}-{n}"
    job.mkdir()
    return job


def run(out, env, exe, case, panel, timing_only, tag, single, points):
    job = folder(out, case, tag)
    settings = dict(env, QV_WRITE_PROFILE_CASE=case, QV_WRITE_PROFILE_JOB=str(job),
                    QV_WRITE_PROFILE_PANEL=str(panel or ""),
                    QV_WRITE_PROFILE_TIMING_ONLY="1" if timing_only else "",
                    QV_SINGLE_WRITE="1" if single else "")
    print("running", job.name, flush=True)
    subprocess.run([str(exe), "-test.run=^TestLargeWriteHTTPProfile$", "-test.v", "-test.timeout=10m"],
                   cwd=ENGINE, env=settings, check=True)
    result = json.loads((job / "result.json").read_bytes())
    assert result["Points"] == points and result["Checks"] > 0
    if single:
        assert result["Batch"] == 1 and sum(t.get("APICalls", 0) for t in result["Tables"]) == points
    if not timing_only:
        pprof(exe, job, "cpu-flat.txt", "-top", "-nodecount=25", "-unit=ms")
        pprof(exe, job, "cpu-cum.txt", "-top", "-cum", "-nodecount=55", "-unit=ms")
        pprof(exe, job, "cpu-traces.txt", "-traces", "-unit=ms")
        pprof(exe, job, "block-cum.txt", "-top", "-cum", "-nodecount=36", "-unit=ms", profile="block")
        pprof(exe, job, "mutex-cum.txt", "-top", "-cum", "-nodecount=25", "-unit=ms", profile="mutex")
        pprof(exe, job, "alloc-cum.txt", "-top", "-cum", "-nodecount=30", "-sample_index=alloc_space", profile="allocs")
        pprof(exe, job, "alloc-objects.txt", "-top", "-cum", "-nodecount=30", "-sample_index=alloc_objects", profile="allocs")
    return dict(case=case, timing_only=timing_only, single=single, folder=job.name, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--cases", choices=CASES, nargs="+", default=list(CASES))
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--timing-only", action="store_true")
    parser.add_argument("--single", action="store_true", help="call Write one point at a time")
    parser.add_argument("--points", type=int, default=POINTS, help="points per case, default 20 million")
    parser.add_argument("--memtable", type=int, default=0, help="Options.MemtableBytes for this build")
    parser.add_argument("--handles", action="store_true", help="write float batches through PrepareTags handles")
    parser.add_argument("--zstd-fast", action="store_true", help="force the zstd fast encoder for part frames")
    parser.add_argument("--tag", default="")
    parser.add_argument("--no-build", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off", GOMEMLIMIT="off", GOGC="100")
    exe = out / "matrix.test.exe"
    if args.no_build:
        if not exe.exists():
            parser.error(f"{exe} is missing; drop --no-build")
    else:
        exe = build(out, env, args.points, args.memtable, args.handles, args.zstd_fast)
    build_meta = {
        "baseline": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=REPO).strip(),
        "go": subprocess.check_output(["go", "version"], text=True, cwd=REPO).strip(),
        "platform": platform.platform(), "cpu": platform.processor(),
        "gomaxprocs": 4, "gogc": 100, "gomemlimit": "off",
        "points": args.points, "memtable_bytes": args.memtable, "handles": args.handles, "zstd_fast": args.zstd_fast,
        "batch_default": 512, "sync_mode": "Synced",
        "offline_cores": os.cpu_count(),
    }
    receipt = out / "build.json"
    previous = json.loads(receipt.read_bytes()) if receipt.exists() else None
    if previous is not None:
        for key in ("baseline", "go", "platform", "gomaxprocs", "gogc", "gomemlimit", "points",
                    "memtable_bytes", "handles", "zstd_fast"):
            old = previous.get(key)
            # Builds written before a field existed used the plain defaults.
            old = {"memtable_bytes": 0, "handles": False, "zstd_fast": False}.get(key, old) if key not in previous else old
            if old != build_meta[key]:
                raise SystemExit(f"build.json mismatch on {key}: {old} != {build_meta[key]}")
    receipt.write_text(json.dumps(build_meta, indent=2) + "\n", encoding="utf-8")
    panel = None
    if "field" in args.cases:
        if args.points != POINTS:
            parser.error("the field panel is built for 20 million points only")
        print("preparing BDG field input", flush=True)
        panel = ensure_panel(out, args.source)
    results = out / ("results-single.json" if args.single else
                     "results-refs.json" if args.handles else
                     "results-timing.json" if args.timing_only else "results.json")
    rows = json.loads(results.read_bytes()) if results.exists() else []
    tag = args.tag or ("-single" if args.single else "-refs" if args.handles else "-zstdfast" if args.zstd_fast else "")
    for case in args.cases:
        rows.append(run(out, env, exe, case, panel, args.timing_only, tag, args.single, args.points))
        results.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
