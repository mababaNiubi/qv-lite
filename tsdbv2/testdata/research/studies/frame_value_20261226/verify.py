from pathlib import Path
import json
h=Path(__file__).resolve().parent
for base in (h/'test',h/'hold'):
 folder=base/'check'
 files=list(folder.glob('*.jsonl'));assert len(files)==5
 total=points=ops=alloc=wal=n=0
 for f in files:
    m=json.loads((folder/(f.stem+'.db.json')).read_text())
    assert m['size']==sum(v[0] for k,v in m['files'].items() if '/wal/' not in k)
    assert m['check']['parts']==m['check']['partitions'] and m['check']['visible']==m['write']['n']
    total+=m['size'];n+=m['check']['visible']
    alloc+=sum(v[1] for k,v in m['files'].items() if '/wal/' not in k)
    wal+=sum(v[0] for k,v in m['files'].items() if '/wal/' in k)
    groups={}
    for s in f.read_text().splitlines():
        x=json.loads(s);assert x['charge']<=4<<20 and x['items']<=4096
        ops+=x['ops'];points+=x['points']
        g=groups.setdefault(x['phase'],{})
        g[x['rep'],x['p']]=(x['ops'],x['points'])
    assert 'parallel' in groups
    for k,g in groups.items():
        assert len(g)==(6 if base.name=='test' else 8) and len(set(g.values()))==1
 print(base.name,n,total,total/n,alloc,wal,ops,points)

