from pathlib import Path
import sys,json,os,tempfile,subprocess
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here.parent.parent/'decode_path_20261226'))
import measure
from profile_reads import b,path,query,compileq
stage=os.getenv('READ_STAGE','check')
assert stage in ('.','held','final','check')
dst=here/stage
def build(t):
 parts=[]
 measure.compileq=lambda r,v,a:parts.append(a)
 measure.build(t,0)
 mp=t/'map.json';overlay=json.loads(mp.read_text())
 def put(name,a):
    p=t/name;p.write_text(a,encoding='utf8');overlay['Replace'][str(b.c.parent/'engine'/name)]=str(p)
 file={'.':'segment','held':'defer','final':'compact','check':'cache'}[stage]
 put('segment.go',(dst/(file+'.go.txt')).read_text())
 c=(b.c.parent/'engine'/'part_frame_cache.go').read_text(encoding='utf8').replace('type frameCache struct {','type frameCache struct {\n pressure pressureFlag; missed,shared,small int;index map[frameKey]*node;seg [2]chain')
 c=c.replace('elem := c.byKey','elem := c.byKey').replace('c.mu.Lock()', 'if Policy!=0{return c.lookup(frameKey{ref,frame})};c.mu.Lock()',1)
 c=c.replace('if len(raw) > c.limit {','if Policy!=0{c.save(frameKey{ref,frame},raw,false);return};if len(raw) > c.limit {')
 c=c.replace('c.used += len(raw)','c.used += len(raw);Copied.Add(uint64(len(raw)));note(&MaxCharge,c.used);note(&MaxItems,len(c.byKey))')
 if stage in ('final','check'):c=c.replace('seg [2]chain','seg [3]chain')
 if stage=='held':c=c.replace('if Policy!=0{','if Policy==1||Policy==3{')
 put('part_frame_cache.go',c)
 a=(t/'part_frame.go').read_text(encoding='utf8').replace('type readBuf struct {','type readBuf struct {\n selective,frameHit bool')
 a=a.replace('Hits.Add(1)','b.frameHit=true;Hits.Add(1)').replace('Miss.Add(1)','b.frameHit=false;IoBytes.Add(uint64(n));Miss.Add(1)').replace('b.raw = raw[:0:cap(raw)]','if b.comp[12]==qvp.ZstdFrame{Inflated.Add(uint64(len(raw)))};b.raw = raw[:0:cap(raw)]').replace('b.cache.add(ref, i, raw)','if !b.selective{b.cache.add(ref, i, raw)}')
 put('part_frame.go',a)
 p=(t/'part_reader.go').read_text(encoding='utf8')
 p=p.replace('groupRef struct{ frame','groupRef struct{ index int32;frame').replace('groupRef{frame:','groupRef{index:int32(i),frame:').replace('raw,err:=r.groupData(group)','raw,err:=r.forSeries(group,sid,start>p.minTs||end<p.maxTs)')
 p=p.replace('val := values(c)','val := values(c);if Policy!=0&&p.kind==columncodec.Float64{dst=slices.Grow(dst,len(ts))}',1)
 assert 'r.forSeries' in p and 'index int32' in p
 put('part_reader.go',p)
 mp.write_text(json.dumps(overlay))
 a=parts[0].replace('"io"','"io";"math/rand";"sync/atomic";"runtime/metrics"')
 i=a.index('d, e = db.Open(dir, opts)\n\tck(e)\n\tparts')
 a=a[:i]+(dst/('hold.go.txt' if stage=='held' else 'trace.go.txt')).read_text()+a[i:]
 compileq(t,'base',a)
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    t=Path(td);build(t)
    for n in sys.argv[1:]:
        w=query(t,n,'base','write');chk=query(t,n,'base','check')
        assert w['n']==chk['visible'] and chk['parts']==chk['partitions']
        inv=b.inventory(t/n)
        size=sum(z[0] for k,z in inv.items() if '/wal/' not in k)
        print(n,size,inv,flush=True) if size!=json.loads((here.parent.parent/'headroom_20261226'/(n+'.json')).read_text())['bytes'] else None
        assert size==json.loads((here.parent.parent/'headroom_20261226'/(n+'.json')).read_text())['bytes']
        (dst/(n+'.db.json')).write_text(json.dumps(dict(write=w,check=chk,files=inv,size=size),indent=2))
        print(n,size,flush=True)
        with (dst/(n+'.jsonl')).open('w') as f:subprocess.run([t/'base.exe','trace',path(n),t/n],stdout=f,check=True)


