from pathlib import Path
import json
d=Path(__file__).resolve().parent
q=d.parent/'query_schedule_20261228'
exec((q/'concurrent.py').read_text(encoding='utf8').replace('__import__("pathlib").Path(__file__).with_name("build.py")','(q/"build.py")'))
def patch(name,*pairs,extra=""):
 f=v/(name+".go")
 s=Path(files.get(str(f),f)).read_text(encoding="utf8")
 for x,y in pairs:
  assert x in s,x
  s=s.replace(x,y,1)
 p=a/(f.stem+"X.go")
 p.write_text(s+extra,encoding='utf8')
 files[str(f)]=str(p)
patch('engine/table_ingest',('import (','import ("context";"runtime/trace"\n'),('in.publication.accepted.Store','life[in.seq][0]=monotonicNanos();in.publication.accepted.Store'),('failed = tbl.ingestBlock(blk)','''idx=published+uint64(blk.batches)
 if idx==1{trace.Log(context.Background(),"actor","writer")}
 life[idx][1]=monotonicNanos()
 failed = tbl.ingestBlock(blk)
 life[idx][11]=monotonicNanos()'''),('in.done += uint64(blockBatches(blocks))\n\t\tin.pending','in.done += uint64(blockBatches(blocks))\n\t\tlife[in.done][13]=monotonicNanos()\n\t\tin.pending'),extra='''
var idx uint64
var life [2001][14]int64
''')
patch('engine/table_write',('m.BeginBlock()','life[idx][2]=monotonicNanos();m.BeginBlock()'),('err := tbl.appendWALAndPublish(m)','life[idx][3]=monotonicNanos();err := tbl.appendWALAndPublish(m)'),('m.Publish()','life[idx][9]=monotonicNanos();m.Publish();life[idx][10]=monotonicNanos()'))
patch('engine/table_wal',('lsn, err := tbl.owner.journal.appendFramed','wal.Measure=&life[idx];wal.Stamp=monotonicNanos;lsn, err := tbl.owner.journal.appendFramed'))
patch('wal/shared_wal',('frame []byte) (uint64, error) {\n\tj.mu.Lock()', 'frame []byte) (uint64, error) {\n Measure[4]=Stamp();j.mu.Lock();Measure[5]=Stamp()'),extra='\nvar Measure *[14]int64\nvar Stamp func()int64\n')
patch('wal/wal',('w.mu.Lock()\n\tdefer w.mu.Unlock()\n\tif w.f == nil ||','Measure[6]=Stamp();w.mu.Lock();Measure[7]=Stamp()\n defer w.mu.Unlock()\n if w.f == nil ||'),('n, err := w.f.Write(frames)','n, err := w.f.Write(frames);Measure[8]=Stamp()'))
patch('engine/table_publication',('p.done = done','life[done][12]=monotonicNanos();p.done = done'),('p.done, p.err','if legacy{life[in.done][12]=monotonicNanos()};p.done, p.err'),('func (tbl *Table) waitPublication() error {','func(tbl *Table)waitPublication()error{return tbl.tracked(new(uint64))}\nfunc (tbl *Table) tracked(targetOut *uint64) error {'),('target := p.accepted.Load()','target := p.accepted.Load();*targetOut=target'))
patch('engine/joint_test',('import (','import ("context";"runtime/trace"\n'),('start := time.Now()', '''life=[2001][14]int64{}
var targets [1200]uint64
var times [1200][4]int64
var tf *os.File
if os.Getenv("TR")!=""{tf,err=os.Create(os.Getenv("TR")+sh.name);check(err);check(trace.Start(tf))}
trace.Logf(context.Background(),"anchor","%d",monotonicNanos())
start := time.Now()'''),('defer wg.Done()','defer wg.Done();trace.Logf(context.Background(),"actor","r%d",w)'),('db.waitPublication()','db.tracked(&targets[k])'),('buf[k]=item','times[k]=[4]int64{now,ready,end,delay};buf[k]=item'),('check(db.Flush())\n\t\t\tflush', '''trace.Logf(context.Background(),"anchor","%d",monotonicNanos())
if tf!=nil{trace.Stop();tf.Close()}
check(db.Flush())
            flush'''),('st := db.Stats()', '''fmt.Println("SC",sh.name)
for i,b:=range life{if i!=0{fmt.Println("B",i,b)}}
for i,x:=range times{fmt.Println("Q",i,targets[i],x)}
st := db.Stats()'''))
(a/"life.json").write_text(json.dumps({"Replace":files}))
