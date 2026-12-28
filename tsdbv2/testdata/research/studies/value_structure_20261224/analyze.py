import sys,random,json,bz2,struct,statistics
from pathlib import Path
from collections import Counter,defaultdict
from concurrent.futures import ProcessPoolExecutor
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here.parent/'reading_bwt_20261224'))
import probe
from stream import inspect
mask=bytes.maketrans(b'0123456789',b'##########')
def read(name):
    rng=random.Random(2412)
    with open(probe.paths[name],'rb') as f:
        magic,n,N=struct.unpack('<4sIQ',f.read(16))
        assert magic==b'PAN1'
        for _ in range(n): f.read(int.from_bytes(f.read(2),'little'))
        rows=f.read()
    assert len(rows)==20*N
    ids=memoryview(rows).cast('I')[2::5]
    counts=Counter(ids)
    short=[i for i in range(n) if 0<counts[i]<2048]
    groups=[[i] for i in range(n) if counts[i]>=2048]+[short[i:i+64] for i in range(0,len(short),64)]
    old=rng.sample(groups,min(32,len(groups)))
    unseen=[g for g in groups if g not in old]
    chosen=rng.sample(unseen,min(32,len(unseen))) if unseen else old
    series={i:[] for g in chosen for i in g}
    for j,i in enumerate(ids):
        if i in series:series[i].append(struct.unpack_from('<d',rows,20*j+12)[0])
    return chosen,series,bool(unseen)
def ranges(x,c,rng):
    d=[abs(a-b) for a,b in zip(x,x[1:]) if a!=b]
    if len(d)<10:return
    pred=[statistics.median(d[j-8:j]) for j in range(8,len(d))]
    c['test']+=len(pred)
    for k,p in [('local',pred),('random',rng.sample(pred,len(pred)))]:
        for v,r in zip(d[8:],p):
            c[k+'factor']+=r/2<=v<=2*r
            c[k+'cover']+=v<=2*r
            c[k+'miss']+=v>8*r
def variants(x,c,rng):
    a=[repr(v).encode()+b'\n' for v in x]
    assert all(probe.bits(float(s))==probe.bits(v) for s,v in zip(a,x))
    c['n']+=len(a)
    c['distinct']+=len(set(a))
    rng.shuffle(a)
    yield b''.join(a)
    by=defaultdict(list)
    for j,s in enumerate(a):by[s.translate(mask)].append(j)
    for mode in ('split','column','alias','iid'):
        b=a.copy()
        for shape,idx in by.items():
            pos=[j for j,k in enumerate(shape) if k==35]
            if mode=='split':
                cut=shape.find(b'.')+1
                for j,l in zip(idx,rng.sample(idx,len(idx))):b[j]=a[j][:cut]+a[l][cut:]
            elif mode=='column':
                cols=[[a[j][p] for j in idx] for p in range(len(shape))]
                for p in pos:rng.shuffle(cols[p])
                for j,row in zip(idx,zip(*cols)):b[j]=bytes(row)
            else:
                codes={}
                used=set()
                for j in idx:
                    if mode=='alias' and a[j] in codes:
                        b[j]=codes[a[j]]
                        continue
                    while True:
                        w=bytearray(shape)
                        for p in pos:w[p]=rng.randrange(48,58)
                        v=bytes(w)
                        if mode=='iid' or v not in used:break
                    if mode=='alias':
                        used.add(v)
                        codes[a[j]]=v
                    b[j]=v
        if mode=='alias':assert len(set(b))==len(set(a))
        c[mode+'Distinct']+=len(set(b))
        yield b''.join(b)
    raw=b''.join(a)
    digs=[v for v in raw if 48<=v<=57]
    rng.shuffle(digs)
    yield bytes(digs.pop() if 48<=v<=57 else v for v in raw)
    w=bytearray(raw)
    rng.shuffle(w)
    yield bytes(w)
def run(name):
    groups,series,held=read(name)
    out=[]
    keys=['S','split','column','alias','iid','digits','chars']
    pool=[repr(v).encode()+b'\n' for x in series.values() for v in x]
    random.Random(667).shuffle(pool)
    for g in groups:
        c=Counter()
        parts={k:[] for k in keys+['mixed','orig']}
        for i in g:
            x=series[i]
            ranges(x,c,random.Random(123+i))
            for k,v in zip(keys,variants(x,c,random.Random(444+i)),strict=True):parts[k].append(v+b'\n')
            parts['mixed'].append(b''.join(pool.pop() for _ in x)+b'\n')
            parts['orig'].append(b''.join(repr(v).encode()+b'\n' for v in x)+b'\n')
        c['raw']=sum(map(len,parts['orig']))
        for k,v in parts.items():
            raw=b''.join(v)
            if k!='mixed':assert len(raw)==c['raw']
            z=bz2.compress(raw,9)
            assert bz2.decompress(z)==raw
            c[k]=len(z)
            if k in ('S','column','digits','chars') and name in ('field','bdg'):
                stat=inspect(z)
                for t in ('zero','nonzero','nonzeroBits','zeroBits'):c[k+t]=stat[t]
        out.append(dict(sids=g,**c))
    assert not pool
    (here/(name+'.json')).write_text(json.dumps(dict(held=held,groups=out),indent=1))
    return name
if __name__=='__main__':
    with ProcessPoolExecutor(3) as ex:
        for n in ex.map(run,sorted(probe.paths,key=lambda n:n not in ('field','bdg'))):print(n,flush=True)
