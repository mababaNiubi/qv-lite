"""Build and run the private/shared WAL acceptance pairs in fresh job directories."""

import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[2]
REPO = ENGINE.parent
# Use the same allocation counter as earlier full-archive measurements.
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import allocated, sha

CASES = ("single", "many", "cold")
CATEGORIES = {"CATALOG", "TABLES", "SERIES", "MANIFEST", "HEAD"}


def footprint(job, result):
    root = job / "db"
    totals = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        if path.suffix == ".wal" and path.parent.name == "wal":
            kind = "wal"
        elif path.suffix == ".qvp" and path.parent.name == "data":
            kind = "qvp"
        elif path.name in CATEGORIES:
            kind = path.name
        else:
            raise RuntimeError(f"unexpected or unretired file {path}")
        size = path.stat().st_size
        stats = totals.setdefault(kind, {"files": 0, "bytes": 0, "allocated": 0})
        stats["files"] += 1
        stats["bytes"] += size
        stats["allocated"] += allocated(path, size)
    count = result["Tables"]
    if (totals["qvp"]["bytes"] != result["FinalQVPBytes"] or totals["qvp"]["files"] != count
        or totals["SERIES"]["files"] != count or totals["MANIFEST"]["files"] != count):
        raise RuntimeError(f"unreclaimed or incomplete table layout: {totals}")
    if result["Mode"] == "shared":
        if totals.get("CATALOG", {}).get("files") != 1 or totals.get("TABLES", {}).get("files") != 1:
            raise RuntimeError(f"incomplete managed catalog: {totals}")
    elif any(k in totals for k in ("HEAD", "TABLES", "CATALOG")):
        raise RuntimeError(f"unexpected managed metadata in standalone baseline: {totals}")
    final = {metric: sum(s[metric] for k, s in totals.items() if k != "wal")
             for metric in ("files", "bytes", "allocated")}
    return {"categories": totals, "final": final, "bytes_per_point": final["bytes"] / result["Points"],
            "metadata_bytes": final["bytes"] - totals["qvp"]["bytes"]}


def run(args):
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, GOCACHE=str(REPO / ".gocache"), GOMAXPROCS=str(args.procs),
               GOGC="100", GOMEMLIMIT="off")
    if args.binary:
        binary = args.binary.resolve(strict=True)
    else:
        overlay = {str(ENGINE / ("managed_diag_" + p.name.removesuffix(".in"))): str(p.resolve())
                   for p in sorted(HERE.glob("*_test.go.in"))}
        manifest = out / "overlay.json"
        manifest.write_text(json.dumps({"Replace": overlay}), encoding="utf-8")
        binary = out / ("managed.test.exe" if os.name == "nt" else "managed.test")
        subprocess.run(["go", "test", "-overlay", str(manifest), "-c", "-o", str(binary), "./tsdbv2"],
                       check=True, cwd=REPO, env=env)
    if not args.run:
        print(f"built {binary} (no measurements)")
        return
    meta = {"binary_sha256": sha(binary), "platform": platform.platform(),
            "go_version": subprocess.check_output(["go", "version"], text=True).strip(),
            "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
            "procs": args.procs, "logical_cpus": os.cpu_count(), "gogc": 100, "gomemlimit": "off",
            "rounds": args.rounds, "test_cases": args.cases, "first": args.first,
            "fixture_sha256": {p.name: sha(p) for p in sorted(HERE.glob("*_test.go.in"))}}
    summary = out / "managed-results.json"
    if summary.exists():
        raise FileExistsError(f"existing results at {summary}")
    jobs = []
    for r in range(args.rounds):
        for ci, case in enumerate(args.cases):
            modes = ("private", "shared") if args.first == "private" else ("shared", "private")
            if (r + ci) % 2:
                modes = modes[::-1]
            expected = None
            for mode in modes:
                job = out / f"{r + 1:02}-{case}-{mode}"
                job.mkdir()
                settings = dict(env, QV_MANAGED_JOB=str(job), QV_MANAGED_CASE=case, QV_MANAGED_MODE=mode)
                subprocess.run([str(binary), "-test.run=^TestManagedWALAcceptance$", "-test.timeout=20m"],
                               check=True, cwd=REPO, env=settings)
                result = json.loads((job / "result.json").read_text(encoding="utf-8"))
                result["round"] = r + 1
                result["storage"] = footprint(job, result)
                proof = (result["Points"], result["Queries"]["VerifiedPoints"], result["Queries"]["SHA256"])
                if expected is not None and expected != proof:
                    raise RuntimeError(f"different logical data for {case}: {expected} / {proof}")
                expected = proof
                jobs.append(result)
                (job / "verified.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    summary.write_text(json.dumps({"environment": meta, "jobs": jobs}, indent=2), encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--binary", type=Path, help="use an already built fixture executable")
    parser.add_argument("--run", action="store_true", help="run the measurements; default only builds")
    parser.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    parser.add_argument("--first", choices=("private", "shared"), default="private")
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--procs", type=int, default=8)
    args = parser.parse_args()
    if args.rounds < 1 or args.procs < 1:
        parser.error("rounds and procs must be positive")
    run(args)
