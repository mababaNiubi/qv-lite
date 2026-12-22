"""Profile sustained field and short-series writes with one changed constraint per control."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import REPO, STORE, disk, sha, write_overlay

SCENARIOS = ("field", "high", "limited", "concurrent")
PANELS = REPO / "bin/audit/v2spike/value-split-layout/_panels"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--panels", type=Path, default=PANELS)
    parser.add_argument("--source", type=Path, default=REPO, help="engine source tree to build with this fixture")
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--binary", type=Path, help="reuse an earlier build")
    parser.add_argument("--allocs", action="store_true", help="archive sampled allocations, including the separate verifier")
    parser.add_argument("--block", action="store_true", help="capture blocked goroutine time and a scheduler/syscall trace")
    parser.add_argument("--timing-only", action="store_true", help="disable CPU profiling during comparative timing")
    parser.add_argument("--reads", action="store_true", help="also measure queries after full verification")
    parser.add_argument("--batch", type=int, choices=(1, 512, 8192), default=512)
    parser.add_argument("--cases", choices=SCENARIOS, nargs="+", default=SCENARIOS)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if not args.build_only and "field" in args.cases:
        pin = json.loads((HERE.parent / "value_split/panel-inputs.json").read_bytes())
        if sha(args.panels / "building-all.bin") != pin["building-all"]["data_sha"]:
            raise ValueError("unexpected real sensor panel")
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off", QV_PROFILE_INPUT=str(args.panels.resolve()),
               QV_SCENARIO_BATCH=str(args.batch), QV_SCENARIO_READS="1" if args.reads else "",
               QV_SCENARIO_TIMING_ONLY="1" if args.timing_only else "")
    binary = (args.binary or out / "scenarios.test.exe").resolve()
    if args.binary is None:
        overlay = write_overlay(out)
        spec = json.loads(overlay.read_bytes())
        spec["Replace"][str(STORE / "scenario_profile_test.go")] = str(HERE / "scenarios_test.go")
        spec["Replace"][str(STORE / "scenario_reads_test.go")] = str(HERE.parent / "clock_steps/read_test.go.in")
        source = args.source.resolve()
        spec["Replace"] = {str(source / Path(k).relative_to(REPO)): v for k, v in spec["Replace"].items()}
        overlay.write_text(json.dumps(spec), encoding="utf-8")
        subprocess.run(["go", "test", "-p=1", "-overlay", str(overlay), "-c", "-o", str(binary), "./tsdbv2"],
                       cwd=source, env=env, check=True)
    if args.build_only:
        return
    for name in args.cases:
        job = out / name
        job.mkdir()
        settings = dict(env, QV_SCENARIO=name, QV_SCENARIO_JOB=str(job),
                        GOMEMLIMIT="64MiB" if name == "limited" else "off")
        flags = ["-test.memprofile", str(job / "allocs.pprof"), "-test.memprofilerate=65536"] if args.allocs else []
        if args.block:
            flags.extend(["-test.blockprofile", str(job / "block.pprof"), "-test.blockprofilerate=1000000",
                          "-test.trace", str(job / "trace.out")])
        subprocess.run([str(binary), "-test.run", "^TestWriteCPUScenario$", "-test.timeout=5m", *flags],
                       cwd=REPO, env=settings, check=True)
        result = json.loads((job / "result.json").read_bytes())
        result["disk"] = disk(job, result)
        result["qvp_sha256"] = {p.name: sha(p) for p in sorted((job / "db").rglob("*.qvp"))}
        (job / "result.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(name, result["Checked"], round(result["WriteNS"]/1e6), "ms",
              result["disk"]["final"], "B", flush=True)


if __name__ == "__main__":
    main()
