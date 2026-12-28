from variants import *
def build(t,mode):
 b.build(t,'budget')
 path=t/'map.json'
 rep=json.loads(path.read_text(encoding='utf8'))
 def put(name,a):
    f=t/name;f.write_text(a,encoding='utf8');rep['Replace'][str(b.c.parent/'engine'/name)]=str(f)
 w=(b.c.parent/'engine'/'part_writer.go').read_text(encoding='utf8').replace('type partWriter struct {','type partWriter struct {\n credit int64')
 w=w.replace('codec := pw.store.frameCodec()', '''codec := pw.store.frameCodec()
 if directEnabled{
 pw.credit+=int64(min(len(raw),len(comp)))
 gap:=int64(len(raw)-len(comp))
 if gap>0&&gap*10<=int64(len(raw))&&gap*100<=pw.credit{
 pw.credit-=100*gap
 comp=raw
 }
 }''')
 assert w.count('pw.credit')==3
 put('part_writer.go',w)
 a=(b.c.parent/'engine'/'part_frame.go').read_text(encoding='utf8').replace('"io"','"io";"os";"sync/atomic"')
 a=a.replace('return raw, nil','Hits.Add(1);return raw, nil',1)
 a=a.replace('raw, err := qvp.DecodeFrame','Miss.Add(1);if b.comp[12]==qvp.ZstdFrame{Compressed.Add(1)};raw, err := qvp.DecodeFrame')
 put('part_frame.go',a+'\nvar directEnabled=os.Getenv("DIRECT")=="1"\nvar Hits,Miss,Compressed atomic.Uint64\n')
 path.write_text(json.dumps(rep))
 a=(b.h/'main.go').read_text(encoding='utf8').replace('"io"','"io";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"')
 a=a.replace('f, e := os.Open(path)','if os.Getenv("CACHE")=="off"{opts.FrameCacheBytes= -1};if os.Getenv("CACHE")=="resident"{opts.FrameCacheBytes=64<<20};f, e := os.Open(path)')
 a=a.replace('w := ws[i%len(ws)]','''if i==len(ws){engine.Hits.Store(0);engine.Miss.Store(0);engine.Compressed.Store(0);runtime.ReadMemStats(&ms)}
 w := ws[i%len(ws)]''').replace('var lat []int64','var ms,me runtime.MemStats;var lat []int64')
 a=a.replace('slices.Sort(lat)','''runtime.ReadMemStats(&me);m[[]string{"fixCounts","lineCounts","moveCounts"}[k]]=[]uint64{engine.Hits.Load(),engine.Miss.Load(),engine.Compressed.Load(),(me.TotalAlloc-ms.TotalAlloc)/512};slices.Sort(lat)''')
 compileq(t,'base',a)
 if mode:
    p=t/'ib_codec.go';p.write_text(changed(p.read_text(encoding='utf8'),mode&1,mode&2))
    compileq(t,'opt',a)
def run(t,n,mode):
 for direct in ([0,1] if n!='bdg' else [1,0]):
    os.environ['DIRECT']=str(direct)
    root=t/(n+str(direct))
    def job(k,v='base',cache='normal'):
        os.environ['CACHE']=cache
        return json.loads(subprocess.check_output([t/(v+'.exe'),k,path(n),root]))
    w=job('write');check=job('check')
    if mode:assert job('check','opt')['visible']==check['visible']
    assert check['visible']==w['n'] and check['parts']==check['partitions']
    files=b.inventory(root)
    r=dict(n=n,direct=direct,w=w,check=check,files=files)
    for i,k in enumerate(['size','disk']):r[k]=sum(x[i] for f,x in files.items() if '/wal/' not in f)
    with (h/'db.jsonl').open('a') as f:print(json.dumps(r),file=f)
    print(n,direct,r['size'],w['seconds'],flush=True)
 plans=[(0,'base','normal'),(1,'base','normal'),(0,'base','off'),(1,'base','off')]
 if n in ('field','bdg'):plans.append((0,'base','resident'))
 if mode:plans.extend([(0,'opt','normal'),(1,'opt','normal')])
 for rep in range(2):
    for di,v,c in (plans if not rep else reversed(plans)):
        root=t/(n+str(di))
        x=job('query',v,c)
        with (h/'reads.jsonl').open('a') as f:print(json.dumps(dict(panel=n,di=di,v=v,c=c,rep=rep,**x)),file=f)
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    t=Path(td);mode=int(sys.argv[1]);build(t,mode)
    for n in sys.argv[2:]:run(t,n,mode)
    go(sys.executable,"-B",h/"split.py",t,*sys.argv[2:])


