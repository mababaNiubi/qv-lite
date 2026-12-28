from pathlib import Path
import json,struct,collections
root=Path(__file__).resolve().parent.parent/'block_values_20261224'
for name in ('field','bdg','building-all','buoy'):
    info=json.loads((root/(name+'.json')).read_bytes())
    tags={i:[] for g in info['groups'] for i in g['ids']}
    with open(info['path'],'rb') as f:
        magic,n,N=struct.unpack('<4sIQ',f.read(16))
        for _ in range(n):f.read(int.from_bytes(f.read(2),'little'))
        for i,v in struct.iter_unpack('<8xId',f.read()):
            if i in tags:tags[i].append(round(v*10000))
    h=collections.Counter()
    for x in tags.values():
        for j in range(0,len(x),1024):
            a=x[j:j+1024]
            tails=sorted(set(v%100 for v in a))
            h[len(tails)]+=len(a)
    print(name,sorted(h.items(),key=lambda p:-p[1])[:10],round(sum(v for k,v in h.items() if k<=20)/sum(h.values()),3))
