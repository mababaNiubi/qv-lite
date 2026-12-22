"""Price the extra compact representation on top of the ordered 8-slot index."""
import argparse
import json
import os
from pathlib import Path
import subprocess

from compare import ENGINE, HERE, MEM, REPO, budget_overlay, index_source, replace_once

SHAPES = ("page-pair", "page-full", "page-mixed")
VARIANTS = ("direct", "adaptive")


def adaptive_source(out, direct):
    src = direct.read_text(encoding="utf-8")
    src = replace_once(src, "type seriesPage struct {\n\tsingle *Buffer\n\tslots  *[indexPageSlots]*Buffer\n}\n\n", "")
    a = src.index("\tp := x.pages[id/indexPageSlots]")
    b = src.index("\n}", a)
    src = src[:a] + "\treturn lookupAdaptivePage(x.pages[id/indexPageSlots], id)" + src[b:]
    a = src.index("\tx.pageRows++")
    b = src.index("\n}", a)
    src = src[:a] + "\tx.addAdaptivePage(b)" + src[b:]
    a = src.index("\tfor _, key := range keys {")
    b = src.index("\n\treturn append(out, dense...)", a)
    src = src[:a] + "\tfor _, key := range keys {\n\t\tvisitAdaptivePage(x.pages[key], appendBuffer)\n\t}" + src[b:]
    path = out / "index_adaptive.go"
    path.write_text(src, encoding="utf-8")
    return path


def build(out, env):
    budget = budget_overlay(out)
    direct = index_source(out, True)
    adaptive = adaptive_source(out, direct)
    probe = (HERE.parent / "write_pprof/probe_test.go").read_text(encoding="utf-8")
    cases = "".join(f'\n\t"{name}": {{tags: 250_000, writers: 1, batch: 512, budget: 64 << 20}},' for name in SHAPES)
    anchor = "var writeProfileCases = map[string]writeProfileCase{"
    probe = replace_once(probe, anchor, anchor + cases)
    probe = replace_once(probe, 'for id := range cfg.tags {\n\t\tinput.tags = append(input.tags, fmt.Sprintf("sensor/%06d", id))\n\t}',
                         'input.tags = adaptiveTags(t, tables[0], os.Getenv("QV_WRITE_PROFILE_CASE"), cfg.tags)')
    probe_path = out / "probe_test.go"
    probe_path.write_text(probe, encoding="utf-8")
    compiled = {}
    for name, index in zip(VARIANTS, (direct, adaptive), strict=True):
        files = {
            str(MEM / "index.go"): str(index),
            str(MEM / "budget.go"): str(budget),
            str(MEM / "adaptive_index_test.go"): str(HERE / "adaptive_index_test.go.in"),
            str(ENGINE / "adaptive_profile_test.go"): str(HERE / "adaptive_profile_test.go.in"),
            str(ENGINE / "adaptive_query_clock_test.go"): str(HERE / "final_test.go.in"),
            str(ENGINE / "large_write_http_profile_test.go"): str(probe_path),
            str(ENGINE / "memtable_index_budget_test.go"): str(HERE / "budget_test.go.in"),
        }
        if name == "adaptive":
            files[str(MEM / "adaptive_page.go")] = str(HERE / "adaptive_page.go.in")
        spec = out / f"{name}.json"
        spec.write_text(json.dumps({"Replace": files}), encoding="utf-8")
        binaries = {}
        for pkg in ("engine", "memtable"):
            exe = out / f"{name}-{pkg}.test.exe"
            subprocess.run(["go", "test", "-p=2", "-buildvcs=false", "-vet=off", "-overlay", str(spec), "-c",
                            "-o", str(exe), f"./tsdbv2/internal/{pkg}"], cwd=REPO, env=env, check=True)
            binaries[pkg] = exe
        compiled[name] = binaries
    return compiled


def micro(variants, env):
    results = []
    for name in (*VARIANTS, *reversed(VARIANTS)):
        proc = subprocess.check_output([str(variants[name]["memtable"]), "-test.run=^TestAdaptiveIndexTransitions$",
                                        "-test.bench=^BenchmarkAdaptivePageCosts$", "-test.benchtime=220ms",
                                        "-test.benchmem"], cwd=MEM, env=env, text=True)
        for line in proc.splitlines():
            if line.startswith("BenchmarkAdaptivePageCosts/"):
                results.append(dict(variant=name, line=line))
        print(name, proc, flush=True)
    return results


def measure(out, variants, env, name, shape, query, run):
    job = out / f"{shape}-{name}-{run}"
    job.mkdir()
    test = "TestAdaptivePageActiveQuery" if query else "TestLargeWriteHTTPProfile"
    output = "active.json" if query else "result.json"
    settings = dict(env, QV_WRITE_PROFILE_CASE=shape, QV_WRITE_PROFILE_JOB=str(job),
                    QV_ADAPTIVE_QUERY_JOB=str(job) if query else "")
    print("active" if query else "drain", shape, name, run, flush=True)
    subprocess.run([str(variants[name]["engine"]), f"-test.run=^{test}$", "-test.v", "-test.timeout=10m"],
                   cwd=ENGINE, env=settings, check=True)
    return dict(variant=name, shape=shape, run=run, **json.loads((job / output).read_bytes()))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("out", type=Path)
    p.add_argument("--phase", choices=("all", "micro", "e2e", "write", "active"), default="all")
    p.add_argument("--cases", choices=SHAPES, nargs="+", default=SHAPES)
    p.add_argument("--reverse", action="store_true")
    args = p.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True)
    env = dict(os.environ, GOMAXPROCS="4", GOGC="100", GOMEMLIMIT="off", GOWORK="off",
               QV_WRITE_PROFILE_TIMING_ONLY="1")
    variants = build(out, env)
    for name in VARIANTS:
        subprocess.run([str(variants[name]["memtable"]), "-test.run=^Test(AdaptiveIndexTransitions|MemtableSeriesLookup)$"],
                       cwd=MEM, env=env, check=True)
        subprocess.run([str(variants[name]["engine"]),
                        "-test.run=^Test(IndexStudyMinimumWriteBudget|WriteBufferBudget.*|ExpireDuringFlush)$", "-test.timeout=5m"],
                       cwd=ENGINE, env=env, check=True)
    report = dict(
        base=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
        go=subprocess.check_output(["go", "version"], cwd=REPO, text=True).strip(),
        gomaxprocs=4, micro=[], writes=[], active=[],
    )
    def save():
        (out / "adaptive-results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if args.phase in ("all", "micro"):
        report["micro"] = micro(variants, env)
        save()
    if args.phase in ("all", "e2e", "write"):
        for i, shape in enumerate(args.cases):
            order = VARIANTS[::-1] if (i % 2 != 0) != args.reverse else VARIANTS
            for name in order:
                report["writes"].append(measure(out, variants, env, name, shape, False, "write"))
                save()
    if args.phase in ("all", "e2e", "active"):
        for shape in args.cases:
            for i, name in enumerate((*VARIANTS, *reversed(VARIANTS)), 1):
                report["active"].append(measure(out, variants, env, name, shape, True, f"active-{i}"))
                save()


if __name__ == "__main__":
    main()
