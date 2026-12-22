"""Collect four prespecified field CPU profiles, checking the ordinary on-disk result."""
import argparse
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import REPO, STORE, disk, sha, write_overlay

CACHE = REPO / "bin/audit/v2spike/ingest-waits"


def build(work, binary):
    overlay = write_overlay(work)
    spec = json.loads(overlay.read_bytes())
    spec["Replace"][str(STORE / "field_ingest_cpu_test.go")] = str(HERE / "profile_test.go")
    overlay.write_text(json.dumps(spec), encoding="utf-8")
    subprocess.run(["go", "test", "-p=1", "-overlay", str(overlay), "-c", "-o", str(binary), "./tsdbv2"],
                   cwd=REPO, env=dict(os.environ, GOWORK="off", GOMAXPROCS="4"), check=True)


def comparison_assembly(binary):
    # Convert linked PE virtual addresses into RVAs, matching the profile
    # independently of the loader's chosen base address.
    with binary.open("rb") as f:
        f.seek(0x3c)
        pe = struct.unpack("<I", f.read(4))[0]
        f.seek(pe + 24)
        if struct.unpack("<H", f.read(2))[0] != 0x20b:
            raise ValueError("expected the Windows 64-bit test binary")
        f.seek(pe + 48)
        base = struct.unpack("<Q", f.read(8))[0]
    listing = subprocess.check_output(["go", "tool", "objdump", "-s", r"\(\*DB\)\.appendBatch$", str(binary)], text=True)
    assembly = {}
    for address, code, instruction in re.findall(r"^\s*write\.go:107\s+(0x[\da-f]+)\s+([\da-f]+)\s+([^\r\n]+)", listing, re.M):
        assembly[hex(int(address, 16) - base)] = f"{code}  {instruction.strip()}"
    if not assembly:
        raise ValueError("comparison has no mapped instructions; review the measured source revision")
    return assembly


def capture(cache, out):
    previous = json.loads((HERE.parent / "ingest_waits/receipt.json").read_bytes())
    panel = previous["forecast"]["panel"]["panel_sha256"]
    if sha(cache / "bdg-2017.bin") != panel:
        raise ValueError("field input differs from the wait study")
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="qv-ingest-cpu-") as work:
        work = Path(work)
        binary = out / "tsdbv2.test.exe"
        build(work, binary)
        env = dict(os.environ, GOWORK="off", GOMAXPROCS="4", QV_CPU_JOB=str(work), QV_PROFILE_INPUT=str(cache))
        subprocess.run([str(binary), "-test.run", "^TestFieldIngestCPU$", "-test.count=1",
                        "-test.timeout=5m", "-test.v"], cwd=REPO, env=env, check=True)
        metadata = dict(
            engine=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
            go=subprocess.check_output(["go", "version"], text=True).strip(), panel_sha256=panel,
            write_blob=subprocess.check_output(["git", "hash-object", "--path=tsdbv2/write.go", "tsdbv2/write.go"],
                                               cwd=REPO, text=True).strip(),
            compare_instructions=comparison_assembly(binary), windows=[],
        )
        for i in range(1, 5):
            job = work / f"window-{i}"
            r = json.loads((job / "window.json").read_bytes())
            size = disk(job, r)
            path = out / f"window-{i}.pprof"
            shutil.copyfile(job / "cpu.pprof", path)
            if (r["Rows"] != r["Checked"] or r["Checked"] != previous["rows"] or
                    r["Stats"]["Commits"] != 7 or r["Stats"]["Merges"] != 0 or r["OSCPUNS"] <= 0):
                raise ValueError(f"replay conditions changed in window {i}")
            metadata["windows"].append(dict(profile=path.name, sha256=sha(path), rows=r["Checked"],
                                            wall_ns=r["WallNS"], os_cpu_ns=r["OSCPUNS"], stats=r["Stats"], disk=size))
            if size["final"] != previous["disk"]["final"]:
                print(f"window {i}: final length differs from the archived field database")
        (out / "capture.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=CACHE)
    parser.add_argument("--out", type=Path, default=CACHE / "cpu")
    args = parser.parse_args()
    capture(args.cache.resolve(), args.out.resolve())
