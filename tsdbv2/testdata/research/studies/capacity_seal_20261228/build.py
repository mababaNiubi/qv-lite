from pathlib import Path
import json
p=Path(__file__).resolve()
root=p.parents[5]
e=root/"tsdbv2/internal/engine"
a=root/"bin/audit"/p.parent.name
a.mkdir(exist_ok=True,parents=True)
r={str(e/"studyseal_test.go"):str(p.with_name("probe.go"))}
for name,changes in {"part_writer.go":[("if err := pw.g.AddWords(sid, ts, val);","studyRuns++;if n==1 {studySingles++};if err := pw.g.AddWords(sid, ts, val);"),("if err := pw.g.AddRawValues","studyCopied+=int64(len(ts));if err := pw.g.AddRawValues")],"table_merge.go":[("merged.seq = mergedSeq","studyMerged+=int64(merged.rows);merged.seq = mergedSeq")]}.items():
 s=(e/name).read_text(encoding="utf-8")
 for old,new in changes:
  assert s.count(old)==1
  s=s.replace(old,new)
 (a/name).write_text(s,encoding="utf8")
 r[str(e/name)]=str(a/name)
(a/"overlay.json").write_text(json.dumps({"Replace":r}))
