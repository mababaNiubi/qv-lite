from pathlib import Path
import json,struct,collections,math
root=Path(__file__).resolve().parent.parent/'block_values_20261224'
for name in ('building-all','all-five','field','bdg'):
    info=json.loads((root/(name+'.json')).read_bytes())
    tags={i:[] for g in info['groups'] for i in g['ids']}
    with open(info['path'],'rb') as f:
        magic,n,N=struct.unpack('<4sIQ',f.read(16))
        for _ in range(n):f.read(int.from_bytes(f.read(2),'little'))
        for i,v in struct.iter_unpack('<8xId',f.read()):
            if i in tags:tags[i].append(v)
    def bits(v):return struct.unpack('<Q',struct.pack('<d',v))[0]
    count=miss=wrong=rare=0
    popular=collections.Counter()
    for x in tags.values():
        for j in range(0,len(x),1024):
            a=x[j:j+1024]
            if all(v==struct.unpack('<f',struct.pack('<f',v))[0] for v in a):continue
            prev={}
            hist=collections.Counter()
            for v in a:
                q=round(v*10000)
                err=bits(v)-bits(q/10000)
                key=(q%100,math.frexp(v)[1])
                count+=1
                miss+=err!=0
                wrong+=prev.get(key,0)!=err
                prev[key]=err
                if err:hist[err]+=1
            popular.update(hist)
            rare+=sum(hist.values())-sum(t[1] for t in hist.most_common(8))
    print(name,count,miss,wrong,rare,popular.most_common(6))
