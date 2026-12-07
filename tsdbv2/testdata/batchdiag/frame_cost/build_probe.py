"""Build a test-only overlay on the stock V2 reader, writer and existing field replay."""
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
CLOCK = HERE.parent / "clock_steps"
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from run import REPO, STORE, write_overlay


def build(folder):
    folder.mkdir(parents=True, exist_ok=True)
    overlay = write_overlay(folder)
    mapping = json.loads(overlay.read_bytes())["Replace"]

    def edit(source, name, changes):
        code = source.read_text(encoding="utf-8")
        for old, new in changes:
            if code.count(old) != 1:
                raise ValueError(f"{source.name}: expected one occurrence of {old!r}")
            code = code.replace(old, new)
        dest = folder / name
        dest.write_text(code, encoding="utf-8")
        mapping[str(STORE / name)] = str(dest)

    def hook(name, *changes):
        edit(STORE / name, name, changes)

    hook("part_frame.go",
         ("return raw, nil\n\t\t}", "if queryProbe != nil { queryProbe.SharedHits++ }; return raw, nil\n\t\t}"),
         ("p.f.ReadAt(b.comp, off)", "probeReadAt(p.f, b.comp, off)"),
         ("var raw []byte", "if capture != nil { capture.frame(p, i, b.comp[12], comp) }; var raw []byte"),
         ("switch b.comp[12] {", "started := probeStart(); switch b.comp[12] {"),
         ("b.raw = raw[:0:cap(raw)]", "if q := queryProbe; q != nil { q.expanded(started, b.comp[12], len(raw)) }; b.raw = raw[:0:cap(raw)]"),
         ("crc32c(raw) !=", "probeCRC(raw) !="))
    hook("part_reader.go",
         ("if r.frame != g.frame || r.raw == nil {",
          "if q := queryProbe; q != nil { q.Groups++; if r.frame == g.frame && r.raw != nil { q.LocalHits++ } }; if r.frame != g.frame || r.raw == nil {"))
    hook("rowgroup_reader.go",
         ("run, err := g.next()", "if queryProbe != nil { queryProbe.Entries++ }; run, err := g.next()"),
         ("s.ts, rest, err = decodeTimeBlock", "if capture != nil { capture.run(base, run) }; started := probeStart(); s.ts, rest, err = decodeTimeBlock"),
         ("if err != nil || len(rest) != 0 {",
          "if q := queryProbe; q != nil { q.TimeNS += monotonicNanos()-started; q.Runs++; q.DecodedRows += run.rows }; if err != nil || len(rest) != 0 {"),
         ("s.val, err = decodeValueColumn", "started = probeStart(); s.val, err = decodeValueColumn"),
         ("s.val)\n\treturn err", "s.val)\n if q := queryProbe; q != nil { q.ValueNS += monotonicNanos()-started }; return err"))

    hook("commit.go", ("if err := db.mergeIfNeeded(p.pid);", "if mergeProbe != nil { mergeProbe.trigger = p }; if err := db.mergeIfNeeded(p.pid);"))
    hook("part_writer.go",
         ("groupRows int", "audit *mergeAudit\n groupRows int"),
         ("p.dir = pw.dir", "p.dir = pw.dir\n observeClockExtent(pw)"))
    hook("merge.go",
         ("if err := mergeRows(w, parts, cutoff);",
          "if mergeProbe != nil { w.audit = newMergeAudit(parts, cutoff) }; if err := mergeRows(w, parts, cutoff);"),
         ("return merged, w.pos + archiveHeaderSize, nil",
          "if w.audit != nil { if err := w.audit.finish(merged); err != nil { return nil, 0, err } }; return merged, w.pos + archiveHeaderSize, nil"))
    hook("merge_rows.go",
         ("if err := out.add(c.sid(), ts[first:n], val[first:n]);",
          "if w.audit != nil { w.audit.visit(c, ts[:n], first, &out) }; if err := out.add(c.sid(), ts[first:n], val[first:n]);"))

    for name in ("query_probe", "merge_probe"):
        mapping[str(STORE / (name + ".go"))] = str(HERE / (name + ".go.in"))
    mapping[str(STORE / "field_cost_probe_test.go")] = str(HERE / "probe_test.go")
    mapping[str(STORE / "field_cost_coverage_test.go")] = str(HERE / "coverage_test.go")
    mapping[str(STORE / "field_cost_observer.go")] = str(CLOCK / "observer.go.in")
    edit(CLOCK / "read_test.go.in", "field_cost_reads_test.go", [
        ("id := ids[i%len(ids)]", "if requestTrace != nil { queryProbe = &requestTrace[i] }; id := ids[i%len(ids)]"),
        ("out.TotalNS += ns[i]", "if queryProbe != nil { queryProbe.APINS = ns[i]; queryProbe = nil }; out.TotalNS += ns[i]"),
    ])
    edit(CLOCK / "study_test.go.in", "field_cost_writes_test.go", [
        ("db, err := Open(dbpath, opts)", "sealRows := startWriteProbe(&opts); db, err := Open(dbpath, opts)"),
        ("start += 65536", "start += sealRows"), ("start+65536", "start+sealRows"),
        ("finalizeProfile(t, db)", 'mergeProbe.Phase = "final"; mergeProbe.trigger = nil; finalizeProfile(t, db)'),
        ("for _, cache := range []string", 'if mergeProbe != nil { saveWriteProbe(t, job, r); return }; for _, cache := range []string'),
    ])
    overlay.write_text(json.dumps({"Replace": mapping}), encoding="utf-8")
    binary = folder / ("probe.exe" if os.name == "nt" else "probe")
    subprocess.run(["go", "test", "-c", "-p=1", "-overlay", str(overlay), "-o", str(binary), "./tsdbv2"],
                   cwd=REPO, env=dict(os.environ, GOWORK="off"), check=True)
    return binary
