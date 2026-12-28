from pathlib import Path
import json,struct,collections
h=Path(__file__).resolve().parent
print('|面板|非空测线×分区|<128 点占比|128 至 256 点占比|>256 点占比|')
print('|---|---:|---:|---:|---:|')
for p in sorted((h.parent/'block_values_20261224').glob('*.json')):
    counts=collections.Counter()
    with open(json.loads(p.read_text(encoding='utf8'))['path'],'rb') as f:
        _,n,m=struct.unpack('<4sIQ',f.read(16))
        for _ in range(n):f.read(int.from_bytes(f.read(2),'little'))
        if m>1000000:continue
        for t,i in struct.iter_unpack('<qI8x',f.read()):
            counts[(i,t//(31*86400*10**9))]+=1
    a=sum(v for v in counts.values() if v<128)
    b=sum(v for v in counts.values() if 128<=v<=256)
    assert sum(counts.values())==m
    print(f'|{p.stem}|{len(counts)}|{a/m:.1%}|{b/m:.1%}|{(m-a-b)/m:.1%}|')
