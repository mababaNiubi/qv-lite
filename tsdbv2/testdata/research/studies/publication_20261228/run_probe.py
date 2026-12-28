from pathlib import Path
import sys,json,subprocess as sp,tempfile,hashlib
h=Path(__file__).resolve().parent
prev=h.parent/'ingest_review_20261228'
sys.path.insert(0,str(prev))
from run import env
out=Path('bin/audit').resolve()/h.name
out.mkdir(exist_ok=True,parents=True)
engine=Path('tsdbv2/internal/engine').resolve()
def read(f):return f.read_text(encoding='utf8')
def change(d,a,b):
    assert d.count(a)==1,(a,d.count(a))
    return d.replace(a,b)
def build(mode,dual,test=False):
    overlay={}
    def add(name,d):
        f=out/(mode+name)
        f.write_text(d,encoding='utf8')
        overlay[str(engine/name)]=str(f)
    i=read(engine/'table_ingest.go')
    if mode!='plain':i=change(i,'\t\tfor _, blk := range blocks {\n\t\t\ttbl.recycleLocked','\t\tin.mark()\n\t\tfor _, blk := range blocks {\n\t\t\ttbl.recycleLocked')
    if mode=='diag':
        i=change(i,'type ingest struct {','type ingest struct {\n running []*ingestBlock\n waiting []*sample')
        i=change(i,'blocks, hook := in.queue, in.hook','blocks, hook := in.queue, in.hook; in.running=blocks')
    elif mode=='fence':
        i=change(i,'type ingest struct {','type ingest struct {\n gate fence')
        i=change(i,'in.seq++','in.seq++;in.gate.accepted.Store(in.seq)')
        i=change(i,'"sync"','"sync"\n"sync/atomic"')
        i=change(i,'in.pending -= blockPoints(blocks)','in.pending -= blockPoints(blocks);in.mark()')
        i=change(i,'in.cond.Broadcast()\n\tfor in.done','in.mark();in.cond.Broadcast()\n\tfor in.done')
    i+='\n'+read(h/(mode+'.in'))
    if mode!='diag':
        i=i.replace('samples=append(samples,x)','').replace('var samples []*sample','var samples []*sample;var logMu sync.Mutex')
        if not test:i=i.replace('\n return err\n}', '\n logMu.Lock();samples=append(samples,x);logMu.Unlock();return err\n}')
    if test:
        i=change(i,'type fence struct{','type fence struct{ observed chan struct{}')
        i=change(i,'f.cond.Wait()', 'if f.observed!=nil{select{case f.observed<-struct{}{}:default:}};f.cond.Wait()')
        add('publication_test.go',read(h/'contract.in'))
    add('table_ingest.go',i)
    q=read(engine/'table_query.go')
    add('table_query.go',change(q,'tbl.waitIngest();','tbl.readFence(tag,start,end);'))
    w=read(engine/'table_write.go')
    if mode=='diag':
        w=change(w,'f.reset(pts[0].TS, len(pts))','f.reset(pts[0].TS, len(pts))\n'+read(h/'split.in'))
        w=change(w,'m.Rows += len(pts)','if startProbe!=0{costs.Base=append(costs.Base,[2]int64{int64(len(pts)),monotonicNanos()-startProbe})};m.Rows += len(pts)')
    w+="""
var costs struct{Index int; Split [][4]int64;Base [][2]int64}
func ProbeSummary()any{return []any{samples,costs}}
"""
    add('table_write.go',w)
    if not test:
        f=out/'exports.go'
        f.write_text('package tsdbv2\nimport "github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"\nvar ProbeSummary=engine.ProbeSummary')
        overlay[str(engine.parent.parent/'measure_exports.go')]=str(f)
    cfg=out/(mode+'.json')
    cfg.write_text(json.dumps({'Replace':overlay}))
    if test:return cfg
    main=out/'driver.go'
    d=read(prev/'load.go')
    if dual:d=d.split('func main()')[0]+read(prev/'dual.txt')
    else:d=change(d,'m["total"] = time.Since(start).Seconds()', 'm["total"] = time.Since(start).Seconds();m["stageMS"]=db.ProbeSummary()')
    main.write_text(d,encoding='utf8')
    exe=out/(mode+'.exe')
    sp.run(['go','build','-overlay',cfg,'-o',exe,main],env=env,check=True)
    return exe
tasks={'dense':['s1000','36000000','6000000','2'],'mixed':['mixed'],'churn':['c1000000','4000000','200000','2'],'over':['s1000','36000000','12000000','2']}
def run(mode,case,suffix=""):
    exe=build(mode,case=='mixed')
    args=tasks[case]
    with tempfile.TemporaryDirectory(dir=out) as d:
        def call(action):
            return json.loads(sp.check_output([exe,d,args[0],action,*args[1:]],env=env,timeout=160))
        call('seed')
        x=call('load')
        y=call('read')
        assert x['parts']==y['parts'] and (y['checks']==512 if case=='mixed' else y['window'][2]==2048)
        samples,cost=x.pop('stageMS')
        assert len(samples)==x['readUS'][0]
        data=dict(exe=hashlib.sha256(exe.read_bytes()).hexdigest(),write=x,read=y,queries=samples,cost=cost)
        (h/(mode+'_'+case+suffix+'.json')).write_text(json.dumps(data,separators=(',',':')))
        print(mode,case,x['total'],x['batchUS'],x['readUS'],flush=True)
if __name__=='__main__':
    for arg in sys.argv[1:]:
        if arg=='test':
            cfg=build('fence',False,True)
            sp.run(['go','test','-overlay',cfg,'./tsdbv2/internal/engine','-count=1','-run','Test(Ingest|Query|Concurrent|WriteBuffer|FlushPrefix)','-timeout','180s'],env=env,check=True)
        else:run(*arg.split('_'))
