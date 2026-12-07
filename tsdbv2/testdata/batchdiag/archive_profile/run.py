"""Run one stock V2 final-archive diagnostic in a private temporary directory."""
import argparse
import calendar
import csv
import ctypes
import hashlib
import json
import os
import platform
import shutil
import struct
import subprocess
import tempfile
from collections import deque
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
STORE = HERE.parents[2]
REPO = STORE.parent
ETT_SHA = "6ce1759b1a18e3328421d5d75fadcb316c449fcd7cec32820c8dafda71986c9e"


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def inputs(dest, panels, ett):
    pinned = json.loads((HERE.parent / "value_split/panel-inputs.json").read_bytes())
    hashes = {}
    for name in ("building-all", "buoy-bundle"):
        source = panels / (name + ".bin")
        if sha(source) != pinned[name]["data_sha"]:
            raise ValueError(f"unexpected panel bytes: {source}")
        shutil.copyfile(source, dest / source.name)
        hashes[name] = pinned[name]["data_sha"]
    if sha(ett) != ETT_SHA:
        raise ValueError(f"unexpected ETTm1 source: {ett}")
    with ett.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        tags = ["HUFL", "HULL", "MUFL", "MULL", "LUFL", "LULL", "OT"]
        if reader.fieldnames != ["date", *tags]:
            raise ValueError(reader.fieldnames)
        rows = deque(reader, maxlen=8*7*96)
    if len(rows) != 8*7*96:
        raise ValueError("incomplete held-out period")
    packed = dest / "ett-held.bin"
    with packed.open("wb") as f:
        f.write(struct.pack("<4sIQ", b"PAN1", len(tags), len(tags)*len(rows)))
        for tag in tags:
            f.write(struct.pack("<H", len(tag)) + tag.encode())
        for row in rows:
            ts = calendar.timegm(datetime.fromisoformat(row["date"]).timetuple())*10**9
            for i, tag in enumerate(tags):
                f.write(struct.pack("<qId", ts, i, float(row[tag])))
    hashes["ett-held"] = {"source": ETT_SHA, "panel": sha(packed), "start": rows[0]["date"], "end": rows[-1]["date"]}
    return hashes


def allocated(path, size):
    if os.name != "nt":
        return path.stat().st_blocks * 512
    import msvcrt
    class FileStandardInfo(ctypes.Structure):
        _fields_ = [("allocated", ctypes.c_int64), ("eof", ctypes.c_int64),
                    ("links", ctypes.c_uint32), ("delete", ctypes.c_byte), ("directory", ctypes.c_byte)]
    info = FileStandardInfo()
    with path.open("rb") as f:
        handle = ctypes.c_void_p(msvcrt.get_osfhandle(f.fileno()))
        ok = ctypes.windll.kernel32.GetFileInformationByHandleEx(handle, 1, ctypes.byref(info), ctypes.sizeof(info))
    if not ok or info.eof != size:
        raise OSError(f"could not verify allocated bytes of {path}")
    return info.allocated


def disk(job, result):
    root = job / "db"
    out = dict(final=0, allocated=0, wal=0, wal_allocated=0, data=0, files=0, data_files=0)
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        size = path.stat().st_size
        alloc = allocated(path, size)
        if path.suffix == ".wal":
            out["wal"] += size
            out["wal_allocated"] += alloc
            continue
        if path.suffix == ".qvp":
            out["data"] += size
            out["data_files"] += 1
        elif path.name in ("SERIES", "MANIFEST"):
            out[path.name] = size
        else:
            raise ValueError(f"unaccounted or unretired file: {path}")
        out["final"] += size
        out["allocated"] += alloc
        out["files"] += 1
    layout = result["Layout"]
    if (out["data"] != layout["ArchiveBytes"] or out["data_files"] != layout["Parts"]
            or out["final"] != out["data"] + out["SERIES"] + out["MANIFEST"]):
        raise ValueError(out)
    return out


def write_overlay(base):
    codec = REPO/"internal/columncodec"
    overlay = {str(STORE/("profile_diag_"+f.name)): str(f) for f in HERE.glob("*_test.go")}
    overlay[str(codec/"archive_diagnostic.go")] = str(HERE/"features.go.in")
    overlay[str(codec/"archive_diagnostic_test.go")] = str(HERE/"features_test.go.in")
    path = base/"overlay.json"
    path.write_text(json.dumps({"Replace": overlay}), encoding="utf-8")
    return path


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--panels", type=Path)
    ap.add_argument("--ett", type=Path)
    ap.add_argument("--cost-only", action="store_true")
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()
    if not args.cost_only and (args.panels is None or args.ett is None):
        ap.error("the archive diagnostic requires --panels and --ett")
    with tempfile.TemporaryDirectory(prefix="qv-archive-profile-") as temp:
        base = Path(temp)
        source, out = base/"input", base/"out"
        source.mkdir()
        out.mkdir()
        overlay_path = write_overlay(base)
        env = dict(os.environ, QV_PROFILE_OUTPUT=str(out), QV_PROFILE_INPUT=str(source), GOMAXPROCS="4", GOWORK="off")
        if args.cost_only:
            result = subprocess.check_output(
                ["go","test","-p=1","-overlay",str(overlay_path),"-run","^$","-bench","^BenchmarkArchiveFeatureCost$",
                 "-cpu=1","-count=3","-benchtime=250ms","./internal/columncodec"],cwd=REPO,env=env,text=True)
            args.output.write_text(result, encoding="utf-8")
            return
        hashes = inputs(source, args.panels, args.ett)
        for pkg, test in [("internal/columncodec","TestArchiveProfileSampling"), ("tsdbv2","TestArchiveProfile")]:
            subprocess.run(["go","test","-p=1","-overlay",str(overlay_path),"-count=1","-timeout=8m",
                            "-run",f"^{test}$","-v","./"+pkg],cwd=REPO,env=env,check=True)
        results = []
        for path in sorted(out.glob("*/result.json")):
            result = json.loads(path.read_bytes())
            result["Disk"] = disk(path.parent, result)
            results.append(result)
        if len(results) != 15 or any(r["Rows"] != r["Checked"] for r in results):
            raise ValueError("incomplete profile")
        evidence = dict(go=subprocess.check_output(["go","version"],text=True).strip(),system=platform.platform(),
                        baseline=subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip(),
                        inputs=hashes,controls=json.loads((out/"controls.json").read_bytes()),runs=results)
        args.output.write_text(json.dumps(evidence,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")


if __name__ == "__main__":
    main()
