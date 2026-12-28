from pathlib import Path
import json
d=Path(__file__).resolve().parent
a=d.parents[4]/'bin/audit'/d.name
v=d.parents[3]/'internal'
a.mkdir(parents=True,exist_ok=True)
probe=d.parent/'joint_accept_20261228'/'probe.go'
files={str(v/'engine/joint_test.go'):str(probe)}
for n in ('part_writer','table_merge','table_query','part_frame'):
    s=(v/'engine'/(n+'.go')).read_text(encoding='utf8')
    s=s.replace('if err := tbl.waitPublication(); err != nil {','q0:=monotonicNanos();qerr:=tbl.waitPublication();studyWait=monotonicNanos()-q0;if err:=qerr;err!=nil{').replace('b.raw = raw[:0:cap(raw)]','if b.cache!=nil{studyRaw+=int64(len(raw));studyDisk+=int64(n)};b.raw=raw[:0:cap(raw)]')
    s=s.replace('merged, written, err := tbl.mergePartsWithOptions','m0:=monotonicNanos();merged, written, err := tbl.mergePartsWithOptions').replace('merged.seq = mergedSeq','studyMerge+=monotonicNanos()-m0;studyRows+=int64(merged.rows);merged.seq=mergedSeq').replace('if err := pw.g.AddRawValues','studyCopy+=int64(len(ts));if err := pw.g.AddRawValues').replace('ts, val := buf.TS[:n], buf.val[:n]','studyRuns++;if n==1{studySingle++};ts,val:=buf.TS[:n],buf.val[:n]')
    p=a/('B'+n+'.go')
    p.write_text(s,encoding='utf8')
    files[str(v/'engine'/(n+'.go'))]=str(p)
(a/'B.json').write_text(json.dumps({'Replace':files}))
