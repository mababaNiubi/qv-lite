"""Verify byte identity and measure both production frame builders in one pinned thread."""
import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import REPO, STORE, sha, write_overlay


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=REPO / "bin/audit/v2spike/ingest-waits")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    expected = json.loads((HERE.parent / "ingest_waits/receipt.json").read_bytes())["forecast"]["panel"]
    if os.name != "nt" or sha(args.cache / "bdg-2017.bin") != expected["panel_sha256"]:
        raise ValueError("expected Windows thread cycles and the pinned panel")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    old = subprocess.check_output(["git", "show", "f17a07f:tsdbv2/frame.go"], cwd=REPO, text=True)
    struct = old[old.index("type frameBuilder struct"):old.index("// col is one column")]
    methods = old[old.index("func (f *frameBuilder) reset"):old.index("// decodeFrameColumns")]
    with tempfile.TemporaryDirectory(prefix="qv-field-frames-") as tmp:
        base = Path(tmp)
        previous = base / "previous_test.go"
        previous.write_text('package tsdbv2\nimport ("encoding/binary"; "math")\n'
                            + (struct + methods).replace("frameBuilder", "previousFrameBuilder"), encoding="utf-8")
        path = write_overlay(base)
        spec = json.loads(path.read_bytes())
        spec["Replace"][str(STORE / "previous_wal_test.go")] = str(previous)
        spec["Replace"][str(STORE / "field_wal_test.go")] = str(HERE / "field_frame_test.go")
        path.write_text(json.dumps(spec), encoding="utf-8")
        env = dict(os.environ, GOWORK="off", GOMAXPROCS="1", QV_PROFILE_INPUT=str(args.cache.resolve()),
                   QV_WIRE_OUTPUT=str(args.out.resolve()))
        subprocess.run(["go", "test", "-p=1", "-overlay", str(path), "-count=1", "-run",
                        "^TestFieldWALFrames$", "./tsdbv2"], cwd=REPO, env=env, check=True)


if __name__ == "__main__":
    main()
