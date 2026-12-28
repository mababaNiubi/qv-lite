import json
from pathlib import Path
d=Path(__file__).parent
for key,r in json.loads((d/'results.json').read_text()).items():
 t=r['total'];p=r['tail']
 def rel(k):return round(p[k]/sum(p.values())*100,1)
 print(key,r['pub'],*[round(t[k],1) for k in ('gap','append','write','publish')],round(t['sharedLock']+t['segmentLock'],2),r['p99'],r['e2e'],*[rel(k) for k in ('gap','append','write','later','wake')])
