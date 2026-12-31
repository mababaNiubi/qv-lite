"""Test the checkout or a temporary overlay. No tracked source is replaced."""
from pathlib import Path
import argparse
import json
import subprocess
import sys
import tempfile

here = Path(__file__).resolve().parent
root = here.parents[3]
parser = argparse.ArgumentParser()
parser.add_argument("--candidate", action="store_true", help="try the partial experiment on f4e8553")
parser.add_argument("--run", default="^TestReview", help="go test -run expression")
args = parser.parse_args()
if not args.candidate:
    # Production checkout: the 12 regression groups now live in package test
    # files (review_regression_test.go, boundaries_regression_test.go,
    # send_lifetime_test.go) and run directly with `go test`.
    cmd = ["go", "test", "-race", "-count=1", "-run", args.run, "-timeout", "180s",
           "-v", "./internal/server", "./client"]
    sys.exit(subprocess.run(cmd, cwd=root).returncode)
with tempfile.TemporaryDirectory(prefix="qv-check-") as temp:
    tmp = Path(temp)
    replace = {}
    for f in ("review_test.go", "boundaries_test.go", "lifetime_test.go"):
        directory = "client" if f == "lifetime_test.go" else "internal/server"
        virtual = root / directory / ("handoff_" + f)
        if virtual.exists():
            sys.exit(f"Test name in use: {virtual}")
        replace[str(virtual)] = str(here / f)
    if args.candidate:
        # The zero-context hunks use the exact line numbers of this checkpoint.
        for f, original in {
            "client/lane.go": "3cf27acd552ac5cb9bdcd620325b80abb218ee01",
            "client/stream.go": "cde2651360eb1138711d9c2ccf0dd8ce7328d552",
            "internal/server/stream.go": "c789d537b250cf51d3ab45edde0103046e0a42db",
        }.items():
            dest = tmp / f
            dest.parent.mkdir(exist_ok=True, parents=True)
            data = (root / f).read_bytes().replace(b"\r\n", b"\n")
            blob = subprocess.check_output(["git", "hash-object", "--stdin"], cwd=root, input=data)
            if blob.decode().strip() != original:
                sys.exit(f"{f} differs from f4e8553. Test the checkout without --candidate.")
            dest.write_bytes(data)
            replace[str(root / f)] = str(dest)
        patch = (here / "candidate.patch").read_bytes().replace(b"\r\n", b"\n")
        subprocess.run(["git", "apply", "--no-index", "--unidiff-zero", "-"],
                       cwd=tmp, input=patch, check=True)
    config = tmp / "overlay.json"
    config.write_text(json.dumps({"Replace": replace}), encoding="utf-8")
    cmd = ["go", "test", "-race", "-count=1", "-overlay", str(config),
           "-run", args.run, "-timeout", "120s", "-v", "./internal/server", "./client"]
    sys.exit(subprocess.run(cmd, cwd=root).returncode)
