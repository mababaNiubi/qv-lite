"""Run from the repository root. Only the test build receives the overlays."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parent
sources = {
    "internal/server/gap_test.go": "gap_test.go",
    "client/gap_transport.go": "gap_transport.go",
}
with tempfile.TemporaryDirectory() as tmp:
    short = "--short" in sys.argv
    overlay = Path(tmp) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(Path(name).resolve()): str(root / source) for name, source in sources.items()
    }}))
    shared = "--shared" in sys.argv
    pipeline = "--pipeline" in sys.argv
    with (root / ("short.log" if short else "pipeline.log" if pipeline else "shared.log" if shared else "results.log")).open("w", encoding="utf8") as out:
        subprocess.run(["go", "test", "-overlay", overlay, "./internal/server", "-count=1",
                        "-timeout=240s", "-run", "^TestShortGap$" if short else "^TestPipelineGap$" if pipeline else "^TestSharedGap$" if shared else "^TestServerGap$", "-v"], stdout=out, check=True)
