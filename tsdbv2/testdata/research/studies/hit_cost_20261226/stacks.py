from pathlib import Path
import json
p=Path(__file__).parent/'profile/check/parking.jsonl'
for x in map(json.loads,p.read_text().splitlines()):
 c=x['cycles'];s=sum(c.values())
 print(x['p'],s,round(x['waitNS']),x['counts'][5])
 for k,v in sorted(c.items(),key=lambda x:-x[1])[:5]:
  print(round(v*100/s,2),' '.join(i.split('/')[-1] for i in k.split())[:165])
