"""Overlay a staged-only response for the isolated end-sync control."""
from pathlib import Path
import json, subprocess, tempfile, sys
root=Path(__file__).resolve().parent
prev=root.parent/"server_gap_20261231"
with tempfile.TemporaryDirectory() as tmp:
    d=Path(tmp)
    files={}
    for filename,src in [("internal/server/study_test.go", root/"boundary_test.go"),
                         ("internal/server/gap_test.go",prev/"gap_test.go"),
                         ("client/gap_transport.go",prev/"gap_transport.go")]:
        files[str(Path(filename).resolve())]=str(src)
    wire="internal/wire/study.go"
    (d/"study.go").write_text("""package wire
import "sync/atomic"
var StudyEnd atomic.Bool
func StudyOutcome() string {
    if StudyEnd.Load(){return "study_unconfirmed"}
    return "durable"
}
""")
    files[str(Path(wire).resolve())]=str(d/"study.go")
    for name,old,new in [
        ("internal/server/data.go","s.obs.waiting.Add(1)","if wire.StudyEnd.Load(){return nil};s.obs.waiting.Add(1)"),
        ("internal/server/transport.go",'"outcome": "durable"','"outcome": wire.StudyOutcome()'),
        ("client/client.go",'a.Outcome != "durable"','a.Outcome != wire.StudyOutcome()')]:
        src=Path(name).resolve()
        s=src.read_text(encoding="utf8")
        assert s.count(old)==1
        dst=d/src.name
        dst.write_text(s.replace(old,new),encoding="utf8")
        files[str(src)]=str(dst)
    overlay=d/"setup.json"
    overlay.write_text(json.dumps({"Replace":files}))
    with (root/("repeat.log" if "--repeat" in sys.argv else "boundary.log")).open("w") as f:
        subprocess.run(["go","test","-overlay",overlay,"./internal/server","-count=1","-run","^TestBoundaries$","-v","-timeout=180s"],check=True,stdout=f)
