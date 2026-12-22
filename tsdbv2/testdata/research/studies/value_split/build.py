"""Materialize the pinned V2 engine plus research-only writer/reader hooks."""
import argparse
import io
import os
from pathlib import Path
import shutil
import subprocess
import zipfile

HERE=Path(__file__).resolve().parent
BASE="be68ee3fa53bd1c9910942f147d6c3bc22d70f1f"
DEFAULT_REPO=Path(__file__).resolve().parent
SRC=HERE/"_src"

def env():
    return dict(os.environ,GOMAXPROCS="4",GOWORK="off",GOFLAGS="-buildvcs=false",GOTOOLCHAIN="local")

def replace(name,old,new):
    path=SRC/"tsdbv2"/name
    s=path.read_text(encoding="utf-8")
    if s.count(old)!=1:raise ValueError((name,old,s.count(old)))
    path.write_text(s.replace(old,new),encoding="utf-8")

def materialize(repo):
    archive=subprocess.check_output(["git","-c","safe.directory="+repo.as_posix(),"-C",str(repo),"archive","--format=zip",BASE])
    SRC.mkdir(exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(archive)) as z:z.extractall(SRC)
    for name in ("split_write","split_read","research","split_test"):
        shutil.copyfile(HERE/(name+".go.in"),SRC/"tsdbv2"/(name+".go"))
    replace("rowgroup.go","valueEncoder       valueColumnEncoder","split splitWriter\n\tvalueEncoder       valueColumnEncoder")
    replace("rowgroup.go","values, err := g.valueEncoder.append(g.vals, val)\n\tif err != nil {\n\t\treturn err\n\t}\n\tg.vals = values\n\t","")
    replace("rowgroup.go","voff, vlen := g.addVector(ts)","voff,vlen,err:=g.appendRunColumns(ts,val)\n\tif err!=nil{return err}")
    replace("rowgroup_reader.go","times, values []byte","times, values, clocks []byte")
    replace("rowgroup_reader.go","times: g.vectors[toff : toff+tlen],","times: g.vectors[toff : toff+tlen], clocks:g.vectors,")
    replace("rowgroup_reader.go","var rest []byte","if len(run.values)>0 && (run.values[0]==ordinalColumn || run.values[0]==clockColumn) {return s.decodeSplitRun(base,run)}\n\tvar rest []byte")
    replace("wal.go","type scratchRows struct {","type scratchRows struct {\n\tsplit splitReader")
    replace("part_store.go","type partStore struct {","type partStore struct {\n\texperiment splitControl")
    replace("part_store.go","pw := &partWriter{","return s.splitWriterForID(pid,id,pool)\n}\n\nfunc (s *partStore) splitWriterForID(pid,id uint64,pool *compressPool)*partWriter {\n\tpw := &partWriter{")
    replace("part_store.go","pw.g = newGroupBuilder()","pw.g = newGroupBuilder()\n\tpw.g.split.layout=s.experiment.direct")
    replace("part_format.go","h[4] > partVersion","h[4] > 6")
    replace("part_writer.go","pw.err = pw.image.patch(header, archiveHeaderSize)","if pw.g.split.wroteSplit {header[4]=6; binary.LittleEndian.PutUint32(header[76:],crc32c(header[:76]))}\n\t\t\tpw.err = pw.image.patch(header, archiveHeaderSize)")
    replace("part_writer.go","if err := pw.image.close(); err != nil {","pw.store.observeSplit(\"archiveAppended\")\n\tif err := pw.image.close(); err != nil {")
    replace("part_frame.go","if b.cache != nil {\n\t\tb.cache.add","if measureReads.Load() {expandedBytes.Add(rawLen)}\n\tif b.cache != nil {\n\t\tb.cache.add")
    replace("merge.go","old := make(map[*part]bool","db.parts.observeSplit(\"mergeCoexist\")\n\told := make(map[*part]bool")
    replace("merge.go","db.addStat(func(s *Stats) { s.Merges++","db.parts.observeSplit(\"mergeReclaimed\")\n\tdb.addStat(func(s *Stats) { s.Merges++")
    replace("merge.go","if err := mergeRows(w, parts, cutoff); err != nil {","""var candidate *partWriter
    if layout:=db.researchColdLayout();layout!=0 {
        candidate=db.parts.splitWriterForID(pid,w.id,pool)
        candidate.merged,candidate.groupRows=true,defaultGroupRows
        candidate.g.split.layout=layout
        defer candidate.abort()
    }
    if err := mergeRowsBoth(w,candidate, parts, cutoff); err != nil {""")
    replace("merge.go","merged, err := w.seal()","""if candidate!=nil {
        if err:=candidate.finish();err!=nil{return nil,0,err}
        db.parts.observeSplit("twoCandidates")
        c:=&db.parts.experiment.choices
        c.Trials++
        c.PlainBytes+=w.pos
        c.CandidateBytes+=candidate.pos
        if candidate.pos<w.pos {
            c.Chosen++
            w.abort()
            w=candidate
        } else {candidate.abort()}
        c.ChosenBytes+=w.pos
    }
    merged, err := w.seal()""")
    replace("merge_rows.go","heads := make(cursorHeap, 0, len(parts))","return mergeRowsBoth(w,nil,parts,cutoff)\n}\n\nfunc mergeRowsBoth(w,twin *partWriter,parts []*part,cutoff int64)error {\n\theads := make(cursorHeap, 0, len(parts))")
    replace("merge_rows.go","out := mergeOutput{w: w}","out := mergeOutput{w: w}\n\talt:=mergeOutput{w:twin}")
    replace("merge_rows.go","if err := c.advance(n);","if twin!=nil {if err:=alt.add(c.sid(),ts[first:n],val[first:n]);err!=nil{return err}}\n\t\tif err := c.advance(n);")
    replace("merge_rows.go","return out.flush()","if twin!=nil {if err:=alt.flush();err!=nil{return err}}\n\treturn out.flush()")
    driver=SRC/"tsdbv2/testdata/splitdiag"
    driver.mkdir(exist_ok=True)
    for p in sorted((HERE/"driver").glob("*.go")):shutil.copyfile(p,driver/p.name)
    names=["rowgroup.go","rowgroup_reader.go","wal.go","part_store.go","part_format.go","part_writer.go","part_frame.go","merge.go","merge_rows.go","split_write.go","split_read.go","research.go","split_test.go"]
    subprocess.run(["gofmt","-w",*[str(SRC/"tsdbv2"/n) for n in names],str(driver)],check=True)

def build(repo):
    materialize(repo)
    commands=[
        ["go","test","-count=1","-run","^TestResearch","-v","./tsdbv2"],
        ["go","build","-o",str(HERE/"splitdiag.exe"),"./tsdbv2/testdata/splitdiag"],
    ]
    for cmd in commands:
        subprocess.run(cmd,cwd=SRC,env=env(),check=True)

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--repo",type=Path,required=True)
    build(parser.parse_args().repo.resolve())
