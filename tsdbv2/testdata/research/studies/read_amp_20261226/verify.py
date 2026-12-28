import json,sys
from pathlib import Path
h=Path(__file__).parent
for folder in (h,h/'held',h/'final',h/'check'):
 files=list(folder.glob('*.jsonl'));assert len(files)==5
 total=points=ops=0
 for f in files:
    m=json.loads((folder/(f.stem+'.db.json')).read_text())
    assert m['size']==sum(v[0] for k,v in m['files'].items() if '/wal/' not in k)
    assert m['check']['parts']==m['check']['partitions'] and m['check']['visible']==m['write']['n']
    total+=m['size']
    for s in f.read_text().splitlines():
        x=json.loads(s);assert x['charge']<=4<<20 and x['items']<=4096
        ops+=x['ops'];points+=x['points']
 print(folder.name,total,ops,points)
