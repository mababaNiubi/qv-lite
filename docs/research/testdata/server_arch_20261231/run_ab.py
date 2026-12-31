"""Run the identical overlay benchmark on the pre-change snapshot and current
working tree in ABBA order. Never modifies production files.

Usage:
  python -B docs/research/testdata/server_arch_20261231/run_ab.py <baseline_dir> [modes]
"""
from pathlib import Path
import json
import os
import subprocess
import sys
import tempfile
import time

here = Path(__file__).resolve().parent
baseline = Path(sys.argv[1]).resolve()
modes = sys.argv[2:] if len(sys.argv) > 2 else ["boundary", "writer", "writer1024", "reads"]
cur = Path.cwd()

# LocalHandler is only used by the in-memory boundary row; on baseline snapshot
# UseDiagnosticHandler already exists in old overlays, so we add the method via
# overlay to both client packages identically.
client_transport = here / "local_transport.go"
arch_test = here / "arch_bench_test.go"


def run_one(root: Path, label: str, mode: str, out_dir: Path):
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        test_copy = d / "arch_bench_test.go"
        txt = arch_test.read_text(encoding="utf-8")
        # Remove dead helper referencing undefined UseLocalHandler if local
        # unused; UseLocalHandler is provided by overlay on both trees.
        test_copy.write_text(txt, encoding="utf-8")
        lt_copy = d / "arch_local_transport.go"
        lt_copy.write_text(client_transport.read_text(encoding="utf-8"), encoding="utf-8")
        mapping = {
            str((root / "internal/server/arch_bench_test.go").resolve()): str(test_copy.resolve()),
            str((root / "client/arch_local_transport.go").resolve()): str(lt_copy.resolve()),
        }
        ov = d / "overlay.json"
        ov.write_text(json.dumps({"Replace": mapping}), encoding="utf-8")
        env = dict(os.environ, QV_ARCH_MODES=mode)
        log = out_dir / f"{label}_{mode}_{int(time.time()*1000)}.log"
        t0 = time.time()
        with log.open("w", encoding="utf-8") as f:
            p = subprocess.run(
                ["go", "test", "-count=1", "-overlay", str(ov), "./internal/server",
                 "-run", "^TestArchBench$", "-v", "-timeout=600s"],
                cwd=str(root), env=env, stdout=f, stderr=subprocess.STDOUT,
            )
        dt = time.time() - t0
        print(f"{label} {mode} exit={p.returncode} sec={dt:.1f} log={log.name}", flush=True)
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
            if "ARCH " in line or "READ " in line or "FAIL" in line or "Error" in line:
                print("  " + line.strip(), flush=True)
        if p.returncode != 0 and ("build failed" in log.read_text(encoding="utf-8", errors="replace")):
            raise SystemExit(f"build failed for {label}; aborting ABBA")


out_dir = here / "ab_results"
out_dir.mkdir(exist_ok=True)
for mode in modes:
    # ABBA order: baseline, current, current, baseline (or B A A B alternating by mode index).
    seq = [("baseline", baseline), ("current", cur), ("current", cur), ("baseline", baseline)]
    for label, root in seq:
        run_one(root, label, mode, out_dir)
