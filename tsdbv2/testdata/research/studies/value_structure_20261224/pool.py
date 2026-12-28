from analyze import *
def test(name):
    groups,series,held=read(name)
    assert held
    data=json.loads((here/(name+'.json')).read_bytes())['groups']
    slots={}
    for i,x in series.items():
        a=[repr(v).encode()+b'\n' for v in x]
        random.Random(444+i).shuffle(a)
        slots[i]=a
    result={}
    for m in (1,4,32):
        rng=random.Random(994)
        out=[]
        for j in range(0,len(groups),m):
            pool=defaultdict(list)
            for g in groups[j:j+m]:
                for i in g:
                    for v in slots[i]:pool[v.translate(mask)].append(v)
            for values in pool.values():rng.shuffle(values)
            for g in groups[j:j+m]:
                c=Counter()
                parts=[]
                for i in g:
                    a=[pool[v.translate(mask)].pop() for v in slots[i]]
                    c['distinct']+=len(set(a))
                    parts.append(b''.join(a)+b'\n')
                raw=b''.join(parts)
                assert len(raw)==data[len(out)]['raw'] and g==data[len(out)]['sids']
                z=bz2.compress(raw,9)
                assert bz2.decompress(z)==raw
                c['bytes']=len(z)
                out.append(dict(c))
            assert not any(pool.values())
        result[m]=out
        print(name,m,sum(r['bytes'] for r in out),sum(r['distinct'] for r in out),flush=True)
    return result
if __name__=='__main__':
    result={name:test(name) for name in ['bdg','field']}
    (here/'pools.txt').write_text(json.dumps(result,indent=1))
