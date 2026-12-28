import json,pathlib
h=pathlib.Path(__file__).parent
for f in sorted(h.glob('*.json')):
 w,c,inv=json.loads(f.read_text())
 print(f.stem,w.get('pass'),w.get('again'),*[sum(v[i] for k,v in inv.items() if '/wal/' not in k) for i in (0,1)],sum(v[0] for k,v in inv.items() if '/wal/' in k),c['parts'])
