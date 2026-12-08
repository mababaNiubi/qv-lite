"""Run the write-memory diagnostics against the current engine."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
ENGINE = REPO / "tsdbv2/internal/engine"
pattern = sys.argv[1] if len(sys.argv) > 1 else "^TestWriteBudget(Partition)?Probe$"


with tempfile.TemporaryDirectory(prefix="qv-write-budget-") as temp:
    overlay = Path(temp) / "overlay.json"
    replacements = {
        str(ENGINE / ("write_budget_" + source.name.removesuffix(".in"))): str(source)
        for source in sorted(HERE.glob("*_test.go.in"))
    }
    replacements[str(ENGINE / "archive/write_budget_image_probe.go")] = str(HERE / "image_probe.go.in")
    overlay.write_text(json.dumps({"Replace": replacements}), encoding="utf-8")
    env = dict(os.environ, QV_WRITE_BUDGET_PROBE="1", GOMAXPROCS="4")
    subprocess.run(
        ["go", "test", "-vet=off", f"-overlay={overlay}", "./tsdbv2/internal/engine",
         "-run", pattern, "-count=1", "-timeout=5m", "-v"],
        check=True, cwd=REPO, env=env,
    )
