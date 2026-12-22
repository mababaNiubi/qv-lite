"""Build two isolated test binaries. No product files are modified."""
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROFILE = HERE.parent/"archive_profile"
sys.path.insert(0,str(PROFILE))
from run import REPO, STORE, write_overlay

def build(base, variant):
    base.mkdir(parents=True,exist_ok=True)
    overlay=write_overlay(base)
    mapping=json.loads(overlay.read_bytes())["Replace"]
    def hook(name, replacements):
        source=(STORE/name).read_text(encoding="utf-8")
        for old,new in replacements:
            if source.count(old)!=1:
                raise ValueError(f"{name}: missing or duplicate hook {old}")
            source=source.replace(old,new)
        dest=base/name
        dest.write_text(source,encoding="utf-8")
        mapping[str(STORE/name)]=str(dest)
    # The common observer runs once per sealed extent. It hashes only the
    # existing sparse index, never the payload inside the timed write path.
    hooks=[("p.dir = pw.dir","p.dir = pw.dir\n\tobserveClockExtent(pw)")]
    if variant=="step":
        hooks += [
            ("groupRows int","stockFrameDelta int\n\tgroupRows int"),
            ("len(pw.raw)+g.rawLen()", "len(pw.raw)+pw.stockFrameDelta+g.rawLen()"),
            ("off, n := g.appendTo", "if g.clock != nil { pw.stockFrameDelta += g.clock.frameDelta(g) }; off, n := g.appendTo"),
            ("pw.frames++", "pw.stockFrameDelta = 0\n\tpw.frames++"),
            ("pw.err = pw.image.patch(header", "if pw.merged { header[4]=clockExtentVersion; binary.LittleEndian.PutUint32(header[76:],crc32c(header[:76])) }; pw.err = pw.image.patch(header"),
        ]
        hook("merge.go",[("w.merged, w.groupRows = true, defaultGroupRows","w.merged, w.groupRows = true, defaultGroupRows\n\tw.g.clock = &clockGeometry{}")])
        hook("part_format.go",[("h[4] > partVersion","(h[4] > partVersion && h[4] != clockExtentVersion)")])
        hook("rowgroup.go",[
            ("type groupBuilder struct {","type groupBuilder struct {\nclock *clockGeometry"),
            ("g.runTab = g.runTab[:0]","if g.clock != nil { g.clock.reset() }; g.runTab = g.runTab[:0]"),
            ("return 48 + len(g.runTab)","extra:=0; if g.clock != nil { extra=g.clock.table+g.clock.vectors }; return extra + 48 + len(g.runTab)"),
            ("g.vecs = appendTimeBlock(g.vecs, ts, g.base)", "if g.clock == nil { g.vecs = appendTimeBlock(g.vecs, ts, g.base) } else { g.vecs = g.clock.vector(g.vecs, ts, g.base) }"),
            ("voff, vlen := g.addVector(ts)","voff, vlen := g.addVector(ts)\nif g.clock != nil { g.clock.reference(voff,vlen) }"),
        ])
        hook("codec.go",[("flag := src[0]\n\tsrc = src[1:]\n\tif flag == timeSingle", "flag := src[0]\n\tsrc = src[1:]\n\tif flag==exceptionClock {return decodeExceptionClock(src,base,rows,dst)}\n\tif flag == timeSingle")])
        for name in ("clock.go","geometry.go","clock_unit_test.go"):
            mapping[str(STORE/("step_research_"+name))]=str(HERE/(name+".in"))
    hook("part_writer.go",hooks)
    # Observing the immutable writer directory is a test-only package hook.
    mapping[str(STORE/"step_research_observer.go")]=str(HERE/"observer.go.in")
    for name in ("study_test.go","read_test.go"):
        mapping[str(STORE/("step_research_"+name))]=str(HERE/(name+".in"))
    overlay.write_text(json.dumps({"Replace":mapping}),encoding="utf-8")
    binary=base/("study.exe" if os.name=="nt" else "study")
    subprocess.run(["go","test","-c","-p=1","-overlay",str(overlay),"-o",str(binary),"./tsdbv2"],
                   cwd=REPO,env=dict(os.environ,GOWORK="off"),check=True)
    return binary
