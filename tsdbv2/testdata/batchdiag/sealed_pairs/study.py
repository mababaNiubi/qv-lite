"""Compare sealed-pair flushes against a stock checkout on the same Windows volume."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import REPO, STORE, disk, write_overlay


def build(source, dest, env, trace_wait, extra_overlay=None):
    dest.mkdir()
    overlay = write_overlay(dest)
    spec = json.loads(overlay.read_bytes())["Replace"]
    for name, template in {
        "scenario_profile_test.go": HERE.parent / "ingest_cpu/scenarios_test.go",
        "scenario_reads_test.go": HERE.parent / "clock_steps/read_test.go.in",
        "pair_study_windows_test.go": HERE / "study_windows_test.go",
        "pair_live_reads_test.go": HERE / "live_reads_test.go",
    }.items():
        spec[str(STORE / name)] = str(template)
    spec = {str(source / Path(k).relative_to(REPO)): v for k, v in spec.items()}
    if trace_wait:
        engine = source / "tsdbv2"
        spec[str(engine / "pair_query_wait.go")] = str(HERE / "query_wait.go.in")
        spec[str(engine / "pair_tail_test.go")] = str(HERE / "tail_test.go")
        for name, family in [("query.go", "four"), ("latest.go", "latest")]:
            original = engine / name
            code = original.read_text(encoding="utf-8")
            if code.count("db.waitIngest()") != 1:
                raise ValueError(f"expected a single public read barrier in {original}")
            instrumented = dest / name
            instrumented.write_text(code.replace("db.waitIngest()", f'pairStudyWait(db, "{family}")'), encoding="utf-8")
            spec[str(original)] = str(instrumented)
    if extra_overlay is not None:
        extra_overlay(source, dest, spec)
    overlay.write_text(json.dumps({"Replace": spec}), encoding="utf-8")
    binary = dest / "pair.test.exe"
    subprocess.run(["go", "test", "-p=1", "-overlay", str(overlay), "-c", "-o", str(binary), "./tsdbv2"],
                   env=env, cwd=source, check=True)
    return binary


def measure(binary, job, env):
    job.mkdir()
    subprocess.run([str(binary), "-test.run", "^TestSealedPairStudy$", "-test.timeout=5m"],
                   env=dict(env, QV_PAIR_JOB=str(job)), cwd=REPO, check=True)
    r = json.loads((job / "result.json").read_bytes())
    r["disk"] = disk(job, r)
    qvp, = (job / "db").rglob("*.qvp")
    # The finalizer rewrites this partition to one extent. Skip only the
    # 32-byte archive envelope and 80-byte part header containing its new ID.
    r["body_sha256"] = hashlib.sha256(qvp.read_bytes()[112:]).hexdigest()
    commits = r["Commits"]
    stats = r["Stats"]
    assert r["Checked"] == 32768 * 64 and len(commits) == stats["PartsWritten"] == stats["Commits"]
    rows = old = 0
    origin = commits[0]["HeadSealedNS"]
    for i, c in enumerate(commits):
        assert c["Tables"] in (1, 2) and c["HeadSealedNS"] <= c["StartNS"] <= c["PublishedNS"]
        if i and i % 4 == 0:
            old += rows
        rows += c["Rows"]
        for key in ("HeadSealedNS", "StartNS", "PublishedNS"):
            c[key] -= origin
    assert rows == r["Checked"] and stats["Merges"] == (len(commits) - 1) // 4
    if r["Mixed"]:
        assert (r["Mixed"]["four"]["Requests"], r["Mixed"]["latest"]["Requests"]) == (256, 1000)
    r["old_rows"], r["pairs"] = old, sum(c["Tables"] == 2 for c in commits)
    return r


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out", type=Path)
    ap.add_argument("--baseline", type=Path, default=REPO)
    ap.add_argument("--candidate", type=Path, required=True)
    ap.add_argument("--trace-wait", action="store_true", help="one mixed 64 MiB pair with query/flush timelines")
    args = ap.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True)
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off")
    sources = {"original": args.baseline.resolve(), "paired": args.candidate.resolve()}
    evidence = dict(go=subprocess.check_output(["go", "version"], text=True).strip(), system=platform.platform(),
                    revisions={k: subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=v, text=True).strip()
                               for k, v in sources.items()}, runs=[])
    binaries = {k: build(v, out / k, env, args.trace_wait) for k, v in sources.items()}
    modes = (True,) if args.trace_wait else (False, True)
    for mixed in modes:
        for limited in modes:
            order = ["original", "paired", "paired", "original"]
            if limited != mixed:
                order = ["paired", "original", "original", "paired"]
            if args.trace_wait:
                order = ["original", "paired"]
            for i, version in enumerate(order):
                mode = "mixed" if mixed else "write"
                memory = "64MiB" if limited else "off"
                job = out / f"{mode}-{memory}-{i+1}-{version}"
                result = measure(binaries[version], job, dict(env, GOMEMLIMIT=memory, QV_PAIR_MIXED=str(int(mixed))))
                if version == "original" and result["pairs"]:
                    raise ValueError("baseline is already pairing")
                evidence["runs"].append(dict(mode=mode, memory=memory, version=version, order=i+1, **result))
                print(job.name, result["pairs"], "pairs,", result["Stats"]["Merges"], "merges,",
                      round(result["WriteNS"]/1e6), "ms,", result["disk"]["final"], "bytes", flush=True)
                archive = "tail-results.json.gz" if args.trace_wait else "study-results.json.gz"
                (out / archive).write_bytes(gzip.compress(json.dumps(evidence).encode(), mtime=0))


if __name__ == "__main__":
    main()
