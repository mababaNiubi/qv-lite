import sys,random,struct,bz2,json,math
from collections import Counter
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here.parent/'reading_bwt_20261224'))
import probe
def select(name):
    with open(probe.paths[name],'rb') as f:
        magic,n,N=struct.unpack('<4sIQ',f.read(16))
        assert magic==b'PAN1'
        for _ in range(n):f.read(int.from_bytes(f.read(2),'little'))
        rows=f.read()
    assert len(rows)==20*N
    ids=memoryview(rows).cast('I')[2::5]
    counts=Counter(ids)
    short=[i for i in range(n) if 0<counts[i]<2048]
    groups=[[i] for i in range(n) if counts[i]>=2048]+[short[i:i+64] for i in range(0,len(short),64)]
    if name in ('field','bdg'):
        old=random.Random(2412).sample(groups,32)
        prev=json.loads((here.parent/'value_structure_20261224'/(name+'.json')).read_bytes())
        excluded=old+[r['sids'] for r in prev['groups']]
        groups=random.Random(1224).sample([g for g in groups if g not in excluded],32)
    series={i:[] for g in groups for i in g}
    for j,i in enumerate(ids):
        if i in series:series[i].append(rows[20*j+12:20*j+20])
    return groups,series
def bz(raw):
    z=bz2.compress(raw)
    assert bz2.decompress(z)==raw
    return len(z)
def digits(tok):
    m,_,e=tok.lstrip(b'-').partition(b'e')
    a,_,b=m.partition(b'.')
    start=len(a)-1+int(e or b'0')
    return tuple((start-j,d) for j,d in enumerate(a+b))
def run(name):
    groups,series=select(name)
    out=[]
    for group in groups:
        cs={k:Counter() for k in (256,1024,4096)}
        raw=[]
        for sid in group:
            w=series[sid]
            t=[repr(struct.unpack('<d',v)[0]).encode() for v in w]
            assert all(probe.bits(float(s))==v for s,v in zip(t,w))
            raw.append(b'\n'.join(t)+b'\n\n')
            ds={s:digits(s) for s in set(t)}
            last={}
            gaps=[]
            for j,v in enumerate(w):
                gaps.append(j-last.get(v,-len(w)-1))
                last[v]=j
            for k,c in cs.items():
                c['n']+=len(w)
                c['line']+=len(w)-len(last)
                prev=None
                for i in range(0,len(w),k):
                    a=t[i:i+k]
                    c['blocks']+=1
                    c['hit']+=len(a)-len(set(a))
                    c['near']+=sum(g<=min(16,j) for j,g in enumerate(gaps[i:i+k]))
                    c['bz']+=12+bz(b'\n'.join(a)+b'\n\n')
                    if len(a)!=k:continue
                    c['full']+=k
                    hist=Counter(p for s in a for p in ds[s])
                    if prev is not None:
                        tot=Counter()
                        for (p,d),v in prev.items():tot[p]+=v
                        for (p,d),v in hist.items():
                            c['bits']+=v*math.log2((tot[p]+5)/(prev[p,d]+.5))
                            c['digits']+=v
                    prev=hist
        out.append(dict(ids=group,whole=bz(b''.join(raw)),sizes=cs))
    (here/(name+'.json')).write_text(json.dumps(dict(path=probe.paths[name],groups=out),indent=1))
    return name
if __name__=='__main__':
    with ProcessPoolExecutor(3) as ex:
        for n in ex.map(run,sorted(probe.paths,key=lambda n:n not in ('field','bdg'))):print(n,flush=True)
