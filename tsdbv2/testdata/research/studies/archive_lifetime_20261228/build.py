from pathlib import Path
import json
import sys

# Reuse the exact workload and overlays. Isolate generated files from prior runs.
d=Path(__file__).resolve().parent
old=d.parent/"seal_growth_20261228"
sys.argv.append("--inventory")
exec((old/"cycles.py").read_text(encoding="utf8").replace('__import__("pathlib").Path(__file__).with_name("build.py")','(old/"build.py")'))
p=a/"cycles.go"
s=p.read_text(encoding="utf8").replace("parts := db.PartCount()",'''fmt.Println("WRITE",st.PartBytes,st.MergeBytes,st.ArchiveCopyBytes,st.ArchiveReclaims,st.ArchiveCopyErrors)
            parts := db.PartCount()''').replace("snap:=db.acquire()",'''waitAsyncMerges(t,db,30*time.Second)
 rs:=db.Stats()
 fmt.Println("REOPEN",rs.ArchiveCopyBytes,rs.ArchiveReclaims,rs.ArchiveCopyErrors)
 snap:=db.acquire()''').replace("count := 512","count := sh.series")
s=s.replace("db, err = openTestTable(dir, opts)",'''for _,path:=range archiveFiles(t,dir){info,err:=os.Stat(path);check(err);fmt.Println("BEFORE",filepath.Base(path),info.Size())}
 db, err = openTestTable(dir, opts)''')
p.write_text(s,encoding="utf8")
overlay=json.loads((a/"enabled.json").read_text())
merge=v/"engine/table_merge.go"
src=Path(overlay["Replace"][str(merge)]).read_text(encoding="utf8")
# Simulate a historical mixed generation only during ingest. Production recovery is unchanged.
for marker in ("tbl.parts.archives.Seal(pid, p.path)", "tbl.parts.archives.Obsolete(partRef{ID: p.id, Partition: pid})"):
    assert marker in src
    src=src.replace(marker,"_ = p")
(a/"mixed.go").write_text(src,encoding="utf8")
overlay["Replace"][str(merge)]=str(a/"mixed.go")
(a/"legacy.json").write_text(json.dumps(overlay))


