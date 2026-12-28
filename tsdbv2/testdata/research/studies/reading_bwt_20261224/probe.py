import array,struct,json,bz2,random,statistics,math
from pathlib import Path
from collections import Counter
here=Path(__file__).resolve().parent
old=here.parent/'compression_gap_20261223'
paths={Path(p).stem:p for f in old.glob('text_bwt_hybrid*.json') for p in [json.loads(f.read_bytes())['path']]}
paths['hourly-strict']=paths['hourly-mixed'].replace('mixed','strict')
paths['field']=paths.pop('field-20m')
paths['bdg']=paths.pop('bdg-2017')
bits=lambda x:struct.pack('<d',x)
def load(name):
    rng=random.Random(2412)
    with open(paths[name],'rb') as f:
        magic,n,N=struct.unpack('<4sIQ',f.read(16))
        assert magic==b'PAN1'
        for i in range(n): f.read(int.from_bytes(f.read(2),'little'))
        rows=f.read()
    assert len(rows)==20*N
    counts=Counter(i for i, in struct.iter_unpack('<8xI8x',rows))
    short=[i for i in range(n) if 0<counts[i]<2048]
    groups=[[i] for i in range(n) if counts[i]>=2048]+[short[i:i+64] for i in range(0,len(short),64)]
    chosen=rng.sample(groups,min(32,len(groups)))
    series={i:[] for g in chosen for i in g}
    for t,i,x in struct.iter_unpack('<qId',rows):
        if i in series: series[i].append((t,x))
    return groups,chosen,series,rng,N

def sample(name):
    groups,chosen,series,rng,N=load(name)
    out=[]
    for g in chosen:
        c=Counter()
        parts=[[],[],[],[],[]]
        for i in g:
            t,x=zip(*series[i])
            w=list(map(bits,x))
            a=[repr(v).encode()+b'\n' for v in x]
            assert all(bits(float(s))==b for s,b in zip(a,w))
            c['n']+=len(x)
            c['f32']+=sum(struct.unpack('f',struct.pack('f',v))[0]==v for v in x)
            c['dec4']+=sum(bits(round(v,4))==b for v,b in zip(x,w))
            gaps=[b-a0 for a0,b in zip(t,t[1:])]
            c['pairs']+=len(gaps)
            if gaps: c['modal']+=max(Counter(gaps).values())
            for j in range(1,len(x)):
                if w[j]==w[j-1]: c['same']+=1;continue
                c['changes']+=1
                if w[j] in w[max(0,j-16):j]: c['recent']+=1
                if j<2:continue
                if w[j]==w[j-2]: c['back']+=1
                if (gaps[j-1]==gaps[j-2]>0 and w[j-1]!=w[j-2] and
                    all(round(v,4)==v for v in x[j-2:j+1]) and
                    bits((2*round(x[j-1]*10000)-round(x[j-2]*10000))/10000)==w[j]): c['step']+=1
            for k,size in enumerate([0,1,8,64,-1]):
                if size==0: b=a
                elif size==-1:b=sorted(a)
                else:
                    chunks=[a[l:l+size] for l in range(0,len(a),size)]
                    rng.shuffle(chunks)
                    b=[v for chunk in chunks for v in chunk]
                parts[k].append(b''.join(b)+b'\n')
        for key,p in zip(['orig','shuffle','b8','b64','sort'],parts):
            raw=b''.join(p)
            z=bz2.compress(raw,9)
            assert bz2.decompress(z)==raw
            c[key]=len(z)
        out.append(dict(c))
    return dict(total=N,streams=len(groups),samples=out)
if __name__=='__main__':
    data={}
    for name in paths:
        data[name]=sample(name)
        print(name,flush=True)
        (here/'sample.json').write_text(json.dumps(data,indent=1))

