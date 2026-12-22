"""Measure stock V2 against retained field panels and bit-verified, compacted archives."""
import argparse
import gzip
import json
import os
import platform
import shutil
import subprocess
import tempfile
from pathlib import Path

from build_probe import CLOCK, HERE, REPO, build
from run import disk, sha

NAMES = {
    "buoy": ("", "four"),
    "room-jitter": ("jitter", "four"),
    "bdg-2016-q1": ("sustained", "four"),
    "parking": ("", "latest"),
    "daily-gaps": ("", "latest"),
}
BATCHES = ("1", "16", "128", "256", "512", "2048", "8192", "65536", "var", "4x512")
RAW = HERE / "measurements.json.gz"


def read_json(path):
    return json.loads(path.read_bytes())


def verified_archives(cache):
    sources = {}
    for name, (subdir, _) in NAMES.items():
        study = cache / subdir
        archive = study / "jobs" / f"1-{name}-512-stock"
        record = read_json(archive / "receipt.json")
        evidence = {"": "measurements", "jitter": "jitter", "sustained": "sustained"}[subdir]
        with gzip.open(CLOCK / (evidence + ".json.gz")) as f:
            old = json.load(f)
        pinned = next(r for r in old["runs"] if r["Name"] == name and r["Variant"] == "stock"
                      and r["Round"] == 1 and r["Batch"] == "512")
        current_disk = disk(archive, record)
        lengths_match = all(current_disk[k] == size for k, size in record["Disk"].items()
                            if k not in ("allocated", "wal_allocated"))
        if pinned != record or not lengths_match:
            raise ValueError(f"archive receipt or files differ: {name}")
        panel = study / "panels" / (name + ".bin")
        meta = old["plan"]["panel"] if subdir == "sustained" else old["plan"]["panels"][name]
        if sha(panel) != meta["panel_sha256"]:
            raise ValueError(f"panel hash differs: {name}")
        sources[name] = (archive, panel, record)
    return sources


def invoke(binary, test, extra):
    env = dict(os.environ, GOWORK="off", GOMAXPROCS="4", **extra)
    result = subprocess.run([str(binary), "-test.run", "^" + test + "$", "-test.timeout", "8m"],
                            cwd=REPO, env=env, capture_output=True, text=True)
    if result.returncode or "PASS" not in result.stdout:
        raise RuntimeError(result.stdout + result.stderr)


def window_coverage(binary, job, name, panel, costs):
    dest = job / "coverage.json"
    invoke(binary, "TestFieldWindowCoverage", dict(QV_COST_DB=str(job/"db"), QV_CLOCK_INPUT=name,
           QV_PROFILE_INPUT=str(panel.parent), QV_COST_RESULT=str(dest)))
    cover = read_json(dest)
    trace = costs["Queries"]["default"]["Rounds"][0]["Samples"]
    if len(cover) != len(trace) or any((s["Runs"], s["DecodedRows"]) != (w["Runs"], w["DecodedRows"])
                                       for s, w in zip(trace, cover)):
        raise ValueError("independent window inspection disagrees with stock API")
    costs["Coverage"] = cover


def query_job(binary, base, name, source):
    archive, panel, ref = source
    family = NAMES[name][1]
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        job = Path(tmp)
        shutil.copytree(archive / "db", job / "db")
        dest = job / "cost.json"
        invoke(binary, "TestFieldQueryCosts", dict(QV_COST_DB=str(job/"db"), QV_CLOCK_INPUT=name,
               QV_PROFILE_INPUT=str(panel.parent), QV_COST_FAMILY=family, QV_COST_RESULT=str(dest)))
        costs = read_json(dest)
        if family == "four":
            window_coverage(binary, job, name, panel, costs)
    for mode, cell in costs["Queries"].items():
        old = ref["Queries"][mode + "/" + family]
        for run in cell["Rounds"]:
            for side in ("Traced", "Control"):
                if any(run[side][k] != old[k] for k in ("Requests", "Rows", "Frames", "FileBytes", "Expanded")):
                    raise ValueError(f"changed query trace: {name} {mode} {side}")
            samples = run["Samples"]
            for key, refkey in (("Reads", "Frames"), ("FileBytes", "FileBytes"), ("Expanded", "Expanded")):
                if sum(s[key] for s in samples) != old[refkey]:
                    raise ValueError(f"frame counter disagrees: {key}")
            for key in ("Rows", "Runs", "Frames"):
                sample_key = {"Rows": "DecodedRows", "Runs": "Runs", "Frames": "Reads"}[key]
                if sum(s[sample_key] for s in samples) != cell["Replay"][key]:
                    raise ValueError(f"memory replay disagrees: {key}")
            if any(s["DecodedRows"] < (4 if family == "four" else 1) or
                   s["Groups"] != s["Reads"] + s["SharedHits"] + s["LocalHits"] for s in samples):
                raise ValueError("missing archive query work")
    return costs


def write_job(binary, base, name, batch, limit, seal, source):
    _, panel, ref = source
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        job = Path(tmp)
        invoke(binary, "TestClockStudy", dict(QV_CLOCK_JOB=tmp, QV_CLOCK_INPUT=name, QV_CLOCK_BATCH=batch,
               QV_PROFILE_INPUT=str(panel.parent), QV_COST_PARTS=str(limit), QV_COST_SEAL=str(seal)))
        record = read_json(job / "write-cost.json")
        study = record["Study"]
        record["Disk"] = disk(job, study)
    if study["Checked"] != ref["Rows"] or study["Rows"] != ref["Rows"]:
        raise ValueError("final point count")
    if (limit, seal) == (1, 65536):
        cache = panel.parent.parent
        original = read_json(cache / "jobs" / f"1-{name}-{batch}-stock" / "receipt.json")
        if any(study[k] != original[k] for k in ("Layout", "Cuts", "Steady")):
            raise ValueError(f"stock geometry/counters changed: {name} {batch}")
    return dict(Name=name, Batch=batch, MaxParts=limit, Seal=seal, **record)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=REPO / "bin/audit/v2spike/clock-steps-v5")
    parser.add_argument("--output", type=Path, default=RAW)
    parser.add_argument("--coverage-only", action="store_true", help="add the window inspection to an existing trace")
    args = parser.parse_args()
    sources = verified_archives(args.cache.resolve())
    evidence = dict(engine=subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip(),
                    go=subprocess.check_output(["go","version"],text=True).strip(), platform=platform.platform(),
                    inputs={n:sha(p) for n,(_,p,_) in sources.items()}, queries={}, writes=[])
    with tempfile.TemporaryDirectory(prefix="qv-frame-cost-") as tmp:
        base = Path(tmp)
        binary = build(base / "build")
        if args.coverage_only:
            with gzip.open(args.output) as f:
                saved = json.load(f)
            if saved["inputs"] != evidence["inputs"] or subprocess.run(
                    ["git","diff","--quiet",saved["engine"],"--",":(top,glob)tsdbv2/*.go","internal/columncodec","go.mod","go.sum"],
                    cwd=REPO).returncode:
                raise ValueError("recorded field source or engine differs")
            evidence = saved
            for name,(archive,panel,_) in sources.items():
                if NAMES[name][1] == "four":
                    with tempfile.TemporaryDirectory(dir=base) as tmp_job:
                        job = Path(tmp_job)
                        shutil.copytree(archive/"db",job/"db")
                        window_coverage(binary,job,name,panel,evidence["queries"][name])
        else:
            for name, source in sources.items():
                evidence["queries"][name] = query_job(binary, base, name, source)
                print("verified query",name,flush=True)
            cells = [("bdg-2016-q1",b,1,65536) for b in BATCHES]
            cells += [(n,"512",1,65536) for n in NAMES if n != "bdg-2016-q1"]
            cells += [("bdg-2016-q1","512",32,n) for n in (65536,16384)]
            for name,batch,limit,seal in cells:
                r = write_job(binary, base, name, batch, limit, seal, sources[name])
                evidence["writes"].append(r)
                print("verified write",name,batch,limit,seal,r["Study"]["Steady"]["Merges"],flush=True)
    args.output.write_bytes(gzip.compress(json.dumps(evidence,separators=(",",":")).encode(),mtime=0))


if __name__ == "__main__":
    main()
