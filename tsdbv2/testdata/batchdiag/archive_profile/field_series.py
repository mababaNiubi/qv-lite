"""Build and retain field cohorts once, then measure the verified archives read-only."""
import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path

from field_inputs import prepare
from run import REPO, disk, sha, write_overlay

SOURCES = {
    "bdg": ("electricity.csv", "https://media.githubusercontent.com/media/buds-lab/building-data-genome-project-2/9b97ccbe90096aff42ed4fd6493bf7ae692d7118/data/meters/raw/electricity.csv"),
    "ghcn": ("ghcn-2024.csv.gz", "https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/2024.csv.gz"),
}


def dump(path, obj):
    with path.open("x", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)
        f.write("\n")


def source_index(key, raw, inputs):
    index = inputs / (key + ".json")
    if not index.exists():
        with tempfile.TemporaryDirectory(dir=inputs) as temp:
            stage = Path(temp)
            data = prepare(key, raw, stage)
            dump(stage / index.name, data)
            for name in data["panels"]:
                panel = stage / (name + ".bin")
                panel.replace(inputs / panel.name)
            # Publishing the index last makes an interrupted import retryable.
            (stage / index.name).replace(index)
    return json.loads(index.read_bytes())


def inspect(job, panel, fresh=False):
    receipt = json.loads((job/"verified.json").read_bytes())
    build = json.loads((job/"build.json").read_bytes())
    cat, n = receipt["Catalog"], receipt["Checked"]
    footprint = disk(job, receipt)
    if (receipt["Name"] != job.name or n != panel["rows"] or cat["Series"] != panel["tags"]
            or cat["LabelBytes"] + 12*cat["Series"] != cat["FileBytes"] or cat["FileBytes"] != footprint["SERIES"]):
        raise ValueError(f"source, catalog and final archive disagree: {job}")
    db = job/"db"
    fingerprint = {p.relative_to(db).as_posix(): sha(p) for p in sorted(db.rglob("*"))
                   if p.is_file() and p.suffix != ".wal"}
    proof = {"panel_sha256": panel["panel_sha256"], "files_sha256": fingerprint}
    inventory = job/"inventory.json"
    if fresh:
        dump(inventory, proof)
    elif json.loads(inventory.read_bytes()) != proof:
        raise ValueError(f"field archive changed since verification: {job}")
    return {"cohort": job.name, "build": build, "visible_points": n, "series": cat["Series"], "label_bytes": cat["LabelBytes"],
            "mean_label_bytes": cat["LabelBytes"]/cat["Series"], "mean_points_per_series": n/cat["Series"],
            "series_fraction_final": cat["FileBytes"]/footprint["final"], "series_bytes_per_point": cat["FileBytes"]/n,
            "final_bytes_per_point": footprint["final"]/n, "disk": footprint, **proof}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cache", required=True, type=Path)
    ap.add_argument("--source", choices=SOURCES, action="append")
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()
    cache = args.cache.resolve()
    inputs, archives = cache/"panels", cache/"archives"
    inputs.mkdir(parents=True, exist_ok=True)
    archives.mkdir(exist_ok=True)
    study = {}
    panels = {}
    for key in args.source or SOURCES:
        filename, url = SOURCES[key]
        data = source_index(key, cache/"sources"/filename, inputs)
        study[key] = {"url": url, **data}
        panels.update(data["panels"])
    pending = [name for name in panels if not (archives/name/"verified.json").is_file()]
    if pending:
        build = {"go": subprocess.check_output(["go","version"], text=True).strip(),
                 "engine_commit": subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip()}
        for name in pending:
            if sha(inputs/(name+".bin")) != panels[name]["panel_sha256"]:
                raise ValueError(f"changed input: {name}")
        with tempfile.TemporaryDirectory(dir=archives, prefix=".field-build-") as temp:
            stage = Path(temp).resolve()
            overlay = write_overlay(stage)
            env = dict(os.environ, QV_PROFILE_OUTPUT=str(stage), QV_PROFILE_INPUT=str(inputs),
                       QV_FIELD_COHORTS=",".join(pending), GOMAXPROCS="4", GOWORK="off")
            subprocess.run(["go","test","-p=1","-overlay",str(overlay),"-count=1","-timeout=20m",
                            "-run","^TestFieldSeriesCatalog$","-v","./tsdbv2"],cwd=REPO,env=env,check=True)
            for name in pending:
                job, target = stage/name, archives/name
                if job.resolve().parent != stage or target.resolve().parent != archives:
                    raise ValueError(f"invalid field cohort path: {name}")
                dump(job/"build.json", build)
                inspect(job, panels[name], fresh=True)
                try:
                    job.rename(target)
                except OSError:
                    if not (target/"inventory.json").is_file():
                        raise
    results = [inspect(archives/name, p) for name, p in panels.items()]
    evidence = {"partition_days": 31, "batch": 8192, "float_precision": 0, "sources": study, "cohorts": results}
    if not args.output.is_file() or json.loads(args.output.read_bytes()) != evidence:
        dump(args.output, evidence)
    for r in results:
        print(r["cohort"],r["series"],r["visible_points"],r["disk"]["SERIES"],r["disk"]["final"],flush=True)


if __name__ == "__main__":
    main()
