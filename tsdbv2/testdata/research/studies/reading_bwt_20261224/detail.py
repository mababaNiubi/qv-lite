from probe import *
from stream import inspect
from itertools import groupby
def measure(name):
    groups,chosen,series,rng,N=load(name)
    out=[]
    for g in chosen:
        c=Counter()
        parts=[[],[],[]]
        for i in g:
            a=[repr(v).encode()+b'\n' for t,v in series[i]]
            c['uniqueSum']+=len(set(a))
            runs=[list(v) for _,v in groupby(a)]
            random.Random(721+i).shuffle(runs)
            parts[2].append(b''.join(b''.join(r) for r in runs)+b'\n')
            parts[0].append(b''.join(a)+b'\n')
            for size in (1,8,64):
                chunks=[a[l:l+size] for l in range(0,len(a),size)]
                rng.shuffle(chunks)
                if size==1: parts[1].append(b''.join(v[0] for v in chunks)+b'\n')
        for key,p in zip(['orig','shuffle','runs'],parts):
            raw=b''.join(p)
            z=bz2.compress(raw)
            assert bz2.decompress(z)==raw
            c[key]=inspect(z)
        out.append(dict(c))
    return out
if __name__=='__main__':
    base=json.loads((here/'sample.json').read_bytes())
    data={}
    for name in paths:
        data[name]=measure(name)
        for a,b in zip(data[name],base[name]['samples'],strict=True):
            for k in ['orig','shuffle']: assert a[k]['bytes']==b[k]
        print(name,flush=True)
        (here/'streams.json').write_text(json.dumps(data,indent=1))
