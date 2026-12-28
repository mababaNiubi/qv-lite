from pathlib import Path
import sys,os,json,tempfile,subprocess as sp
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import b,q,a
body=(h.parent/'cardinality_20261226'/'body.txt').read_text()
body=body.replace('const N=4000000','N:=4000000;if arg[0]==\'h\'{N=1000000};step:=int64(1000000);if arg[0]==\'h\'{step=T0}').replace('step=T0','step=3600000000000').replace('*1000000','*step')
body=body.replace('time.Sleep(time.Until(start.Add(time.Duration(i/2000)*10*time.Millisecond)))','').replace('float64(engine.First.Load())','float64(engine.Stage[4].Load())')
body=body.replace('var ms runtime','''op:=time.Now();_,e=d.PartCount("m");ck(e);m["open"]=time.Since(op).Seconds()
 if os.Getenv("PROF")!=""{f,err:=os.Create(dir+".prof");ck(err);defer f.Close();ck(pprof.StartCPUProfile(f));defer pprof.StopCPUProfile()}
 var ms runtime''').replace('if (i+2000)%500000','''if arg[0]=='h'&&(i+2000)%k==0{ck(d.Flush("m"))}
 if (i+2000)%500000''')
body=body[:body.index('m["first"]')]+'''var st [10]float64;for j:=range st{st[j]=float64(engine.Stage[j].Load())/1e9};m["st"]=st;emit();_=fmt.Sprint
}'''
body=body.replace('m["parts"]=p;', 'm["flush"]=time.Since(start).Seconds();if k==1000000{for p>7&&time.Since(start)<60*time.Second{time.Sleep(time.Millisecond);p,e=d.PartCount("m");ck(e)};assert(p==7)};m["parts"]=p;')
main=q[:q.index('func main')].replace('"io"','"strconv";"runtime/pprof";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"').replace('"encoding/binary"','')+body
if 'real' in sys.argv:
 main=q.replace('"io"','"io";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"').replace('31 * 24 * time.Hour, MaxParts: 1, MemtableBytes: 128 << 20, FlushInterval: -1, Sync: db.Synced','time.Hour').replace('4096','1474').replace('ck(d.WriteFloatBatch("m", pts[:x]))','assert(pts[0].Timestamp==pts[x-1].Timestamp);ck(d.WriteFloatBatch("m", pts[:x]));ck(d.Flush("m"))').replace('m["allocated"] =','var st []float64;for i:=range engine.Stage{st=append(st,float64(engine.Stage[i].Load())/1e9)};m["st"]=st;m["allocated"] =')
def build(t,v):
 mp={};root=b.c.parent
 def patch(name,ed):
  f=root/name;g=t/f.name;s=f.read_text(encoding='utf8')
  for k,x in ed:
   assert k in s,k
   s=s.replace(k,x,1)
  if name=="memtable/table.go":
   i=s.index("type extra struct");s=s[:s.index("id uint32",i)]+s[s.index("rows      []Row",i):]
  if name.endswith("table_ingest.go"):s+="""
var Stage [10]at.Int64
func elapsed(i int)func(){t:=tm.Now();return func(){Stage[i].Add(tm.Since(t).Nanoseconds())}}
"""
  g.write_text(s,encoding='utf8');mp[str(f)]=str(g)
 def timer(k,i):return (k,k+';defer elapsed('+str(i)+')();')
 patch('engine/table_ingest.go',[('package engine','''package engine
import(tm "time";at "sync/atomic")
'''),timer('enqueue(pts []Point) error {',0)])
 patch('engine/table_write.go',[timer('ingestBlock(blk *ingestBlock) error {',1),timer('appendBatch(m *tableBuffer, pts []ingestPoint) {',2),timer('appendWALAndPublish(m *tableBuffer) error {',3)])
 patch('engine/table_commit.go',[timer('commitMemtable(m *tableBuffer, retireWAL bool) ([]uint64, error) {',4),timer('publishFlush(m *tableBuffer, parts []*part) ([]*part, error) {',7)])
 patch('engine/table_flush_rows.go',[timer('writeMemtableParts(m *tableBuffer) ([]*part, error) {',5),timer('encodeMemtable(m *tableBuffer, pool *compressPool) ([]*partWriter, error) {',6)])
 patch('engine/table_merge.go',[timer('selected = slices.Clone(selected)',8)])
 patch('engine/table_wal.go',[timer('appendWALBlock(touched []*seriesBuf) error {',9)])
 if 'd' in v:
  patch('memtable/index.go',[('seed [InlineRows]Row',''),(', wrows: slot.seed[:0]','')])
  patch('memtable/table.go',[
   ('type Buffer struct {','''type Buffer struct {id uint32;block uint32;s *Series;m *Table;one [1]Row;used,visible bool;*extra}
func(b *Buffer) promote(){if b.extra!=nil{return};x:=new(extra);x.wrows=x.seed[:0];if b.used{x.wrows=append(x.wrows,b.one[0])};if b.visible{x.rows=b.one[:]};b.m.mu.Lock();b.extra=x;b.m.mu.Unlock()}
type extra struct {seed [InlineRows]Row
'''.replace('type extra struct {seed [InlineRows]Row','type extra struct {seed [InlineRows]Row')),
   ('return b.rows, b.runs, b.unordered, b.dup, true','if b.extra==nil{if !b.visible{return nil,nil,false,false,false};return b.one[:],nil,false,false,true};return b.rows, b.runs, b.unordered, b.dup, true'),
   ('n := len(b.wrows)\n','if b.extra==nil{b.visible=true;continue};n := len(b.wrows)\n'),
   ('if n := len(b.wrows); n > 0 {','b.promote();if n := len(b.wrows); n > 0 {'),
   ('b := m.buffer(s, cache)','b := m.buffer(s, cache);if !b.used && b.extra==nil{b.one[0]=r;b.used=true}else{b.promote()'),
   ('b.appendRow(r)','b.appendRow(r)}'),
   ('return b.rows, b.runs, b.unordered, b.dup\n','if b.extra==nil{return b.one[:],nil,false,false};return b.rows, b.runs, b.unordered, b.dup\n')])
 if 'm' in v:patch('memtable/index.go',[('const InlineRows = 4','const InlineRows = 1')])
 if 'q' in v:
  patch('qvp/rowgroup.go',[('values, err := g.valueEncoder.appendWords(g.vals, words)','if len(words)==1 && g.valueEncoder.kind==columncodec.Float64 {g.finishRun(sid,ts,binary.LittleEndian.AppendUint64(g.vals,words[0]));return nil};values, err := g.valueEncoder.appendWords(g.vals, words)')])
  patch('qvp/merge_reader.go',[('import (','import ("encoding/binary";'),('if useTicks && kind == columncodec.Float64 {','if run.Rows==1 && kind==columncodec.Float64 && len(run.Values)==8{words[0]=binary.LittleEndian.Uint64(run.Values);visit(run.SID,ts,columncodec.Column{Kind:kind,Words:words},nil,false);continue};if useTicks && kind == columncodec.Float64 {')])
  patch('qvp/value_column.go',[('import (','import ("encoding/binary";'),('if kind == Dynamic','if rows==1&&kind==columncodec.Float64&&len(payload)==8{return columncodec.Column{Kind:kind,Words:[]uint64{binary.LittleEndian.Uint64(payload)}},nil};if kind == Dynamic')])
 (t/'map.json').write_text(json.dumps({'Replace':mp}))
 f=h/('tmp'+v+'.go');f.write_text(main)
 try:sp.run(['go','build','-overlay',t/'map.json','-o',t/(v+'.exe'),f],check=True)
 finally:f.unlink()
with tempfile.TemporaryDirectory() as temp:
 t=Path(temp);done=set()
 for key in sys.argv[1:]:
  if key=='real':continue
  v,arg,r=key.split('.')
  if v not in done:build(t,v);done.add(v)
  d=t/key
  if arg=='hourly':
   def real(mode):return json.loads(sp.check_output([t/(v+'.exe'),mode,a.path('hourly-strict'),d]))
   w=real('write');c=real('check');assert c['visible']==w['n']==247632
   files=b.inventory(d);(h/(key+'.real')).write_text(json.dumps([w,c,files]));print(key,w,c,flush=True);continue
  def run(mode):return json.loads(sp.check_output([t/(v+'.exe'),d,arg,mode]))
  run('seed');w=run('load');files=b.inventory(d);c=run('read')
  assert c['parts']==w['parts']
  (h/(key+'.json')).write_text(json.dumps([w,c,files]))
  print(key,w['cpu'],w['total'],w['parts'],flush=True)
  if os.getenv('PROF'):
   with (h/(key+'.log')).open('wb') as f:sp.run(['go','tool','pprof','-traces',t/(v+'.exe'),str(d)+'.prof'],stdout=f,check=True)

