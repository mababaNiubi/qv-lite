from pathlib import Path
import sys,os,subprocess as sp,tempfile,json
h=Path(__file__).resolve().parent
prev=h.parent/'ingest_review_20261228'
out=Path("bin/audit").resolve()/h.name
out.mkdir(exist_ok=True,parents=True)
e=Path('tsdbv2/internal/engine').resolve()
env=dict(os.environ,GOMAXPROCS='4',CGO_ENABLED='0')
overlay={}
def read(f):return f.read_text(encoding='utf8')
def put(f,d):
    a=out/f.name
    a.write_text(d,encoding='utf8')
    overlay[str(f)]=str(a)
def mod(file,*changes):
    f=e/(file+'.go')
    d=read(f)
    for a,b in changes:
        assert a in d,a
        d=d.replace(a,b)
    put(f,d)
mod('table_memtable',('type tableBuffer struct {','type tableBuffer struct {\n trace *life'),('m := newMemtable()','m := newMemtable();initLife(m)'))
mod('table_flush',('m.sealedAt = monotonicNanos()','m.sealedAt = monotonicNanos();m.trace.Seal=m.sealedAt;m.trace.Bytes=m.CapacityBytes()'),('pids, err := tbl.commit(m)','m.trace.Start=monotonicNanos();pids, err := tbl.commit(m);m.trace.Commit=monotonicNanos()'),('tbl.flush.timing.flushed(', 'm.trace.End=monotonicNanos();tbl.flush.timing.flushed('))
mod('table_commit',('m.Detach()', 'm.Detach();m.trace.Detach=monotonicNanos()'))
mod('table_query',('defer tbl.release(snap)','defer tbl.release(snap);defer finishSpan(beginSpan(snap,"query"))'),('var values []string','if active{defer borrowed(m,sid,rows,monotonicNanos())};var values []string'))
if 'pinMergeInputs' in read(e/'table_merge.go'):
    raise SystemExit("Merge ownership changed. Use merge_ownership_20261228/observe.py for the new source.")
mod('table_merge',('snap := tbl.acquire()', 'snap := tbl.acquire();lifeSpan:=beginSpan(snap,"merge")'),('tbl.release(snap)','finishSpan(lifeSpan);tbl.release(snap)'))
put(e.parent.parent/'life.go', 'package tsdbv2\nimport "github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"\nvar ProbeSummary=engine.ProbeSummary')
overlay[str(e/'life.go')]=str(h/'probe.in')
m=e.parent/'memtable/table.go'
put(m,read(m).replace('import (','import (\n"weak"').replace('n := len(b.wrows)\n\tb.rows =','''n := len(b.wrows)
 if len(b.rows)>4&& &b.rows[0]!=&b.wrows[0]{
    moved++;if moved%127==1{samples=append(samples,weak.Make(&b.rows[0]))}
 }
 b.rows =''')+'''
var moved int
var samples []weak.Pointer[Row]
func ProbeRows()[]int{
 alive:=0
 for _,s:=range samples{if s.Value()!=nil{alive++}}
 return []int{moved,len(samples),alive}
}
''')
cfg=out/'overlay.json'
cfg.write_text(json.dumps(dict(Replace=overlay)))
base=overlay.copy()
for name in sys.argv[1:]:
    overlay=base.copy()
    cfg.write_text(json.dumps(dict(Replace=overlay)))
    dual=name=='mixed'
    d=read(prev/'load.go')
    if dual:d=d.split('func main()')[0]+read(prev/'dual.txt')
    else:d=d.replace('m["total"] = time.Since(start).Seconds()', 'm["total"] = time.Since(start).Seconds();m["stageMS"]=db.ProbeSummary()')
    if name=='medium':d=d.replace('want := 7','want := 3')
    if name=='post':
        src=e/'table_query.go'
        target=out/'post.go'
        target.write_text(read(Path(overlay[str(src)])).replace('addMemtable(snap.active, true)','addMemtable(snap.active, true);holdAfter()'),encoding='utf8')
        overlay[str(src)]=str(target)
        probe=out/'postProbe.go'
        probe.write_text(read(h/'probe.in')+'\nfunc holdAfter(){if os.Getenv("POST")=="load"{time.Sleep(450*time.Millisecond)}}',encoding='utf8')
        overlay[str(e/'life.go')]=str(probe)
        cfg.write_text(json.dumps({'Replace':overlay}))
    main=out/'main.go';main.write_text(d,encoding='utf8')
    exe=out/'mem.exe'
    sp.run(['go','build','-overlay',cfg,'-o',exe,main],env=env,check=True)
    args={'medium':['s100000',4000000,200000,2],'post':['s1000',36000000,6000000,2],'dense':['s1000',36000000,6000000,2],'slow':['s1000',36000000,6000000,2],'mixed':['mixed'],'churn':['c1000000',4000000,200000,2]}[name]
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        def call(mode):
            return json.loads(sp.check_output([exe,tmp,args[0],mode,*map(str,args[1:])],env=dict(env,POST=mode,HOLD=str(int(mode=='load' and name=='slow'))),timeout=240))
        call('seed')
        x=call('load');y=call('read')
        assert x['parts']==y['parts'] and (y['checks']==512 if dual else y['window'][2]==2048)
        data=x.pop('stageMS')
        (h/(name+'.json')).write_text(json.dumps([x,y,*data],separators=(',',':')))
        print(name,x['total'],data[2:4],flush=True)
