"""Prepare go test overlays. --ordinary also compiles the ordinary QVC control."""
import json
from pathlib import Path
import sys

here = Path(__file__).resolve().parent
engine = here.parents[3] / "internal/engine"
output = here.parents[4] / "bin/audit" / here.name
output.mkdir(exist_ok=True, parents=True)
files = {str(engine / "studyseal_test.go"): str(here / "probe.go")}

# One flush worker, one merge worker. Read counters are reset after both drain.
changes = {
    "part_frame.go": [
        ("b.raw = raw[:0:cap(raw)]",
         "studyRead+=n;studyInflate+=int64(len(raw));b.raw = raw[:0:cap(raw)]"),
    ],
    "part_writer.go": [
        ("if err := pw.g.AddStoredWords(sid, ts, val);",
         "studyRuns++;if n==1 {studySingles++};if err := pw.g.AddStoredWords(sid, ts, val);"),
        ("if err := pw.g.AddRawValues",
         "studyCopied+=int64(len(ts));if err := pw.g.AddRawValues"),
    ],
    "table_merge.go": [
        ("merged.seq = mergedSeq", "studyMerged+=int64(merged.rows);merged.seq = mergedSeq"),
    ],
}
for name, edits in changes.items():
    text = (engine / name).read_text(encoding="utf8")
    for old, new in edits:
        assert text.count(old) == 1, old
        text = text.replace(old, new)
    (output / name).write_text(text, encoding="utf8")
    files[str(engine / name)] = str(output / name)
(output / "overlay.json").write_text(json.dumps({"Replace": files}), encoding="utf8")

if "--ordinary" in sys.argv:
    for name in ["part_writer.go", "part_merge_rows.go"]:
        source = Path(files.get(str(engine / name), engine / name))
        dest = output / ("ordinary_" + name)
        text = source.read_text(encoding="utf8").replace(".AddStoredWords(", ".AddWords(")
        dest.write_text(text, encoding="utf8")
        files[str(engine / name)] = str(dest)
    (output / "ordinary.json").write_text(json.dumps({"Replace": files}), encoding="utf8")

