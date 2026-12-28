"""Run from repository root. A regression failure is returned to the caller."""
import json
from pathlib import Path
import subprocess
import tempfile

here = Path(__file__).resolve().parent
engine = here.parents[3] / "internal" / "engine"
m = engine / "manifest.go"
src = m.read_text(encoding="utf8")
for old, new in [
    ("type manifest struct {", "type manifest struct {\n p0MergeFault func(bool) error"),
    ("_, m.appendErr = m.f.Write(manifestFrame(rec))",
     """fault := m.p0MergeFault != nil && len(rec.adds)==1 && len(rec.removes)==8
     if fault { m.appendErr=m.p0MergeFault(false); if m.appendErr!=nil{return m.appendErr} }
     _, m.appendErr = m.f.Write(manifestFrame(rec))"""),
    ("m.appendErr = m.f.Sync()", """m.appendErr = m.f.Sync()
     if fault && m.appendErr==nil {m.appendErr=m.p0MergeFault(true)}"""),
]:
    assert src.count(old) == 1, old
    src = src.replace(old, new)

with tempfile.TemporaryDirectory() as tmp:
    patch = Path(tmp) / "manifest.go"
    patch.write_text(src, encoding="utf8")
    overlay = Path(tmp) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(m): str(patch),
        str(engine / "p0_integrity_test.go"): str(here / "integrity_test.go.in"),
    }}), encoding="utf8")
    raise SystemExit(subprocess.call([
        "go", "test", "-overlay", str(overlay), "-run", "^TestP0", "-count=1",
        "-timeout=60s", "-v", "./tsdbv2/internal/engine"
    ]))

