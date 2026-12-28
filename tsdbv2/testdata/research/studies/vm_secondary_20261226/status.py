import json,sys
from pathlib import Path
h=Path(__file__).parent
for a in map(json.loads,(h/'runs.jsonl').read_text().splitlines()):
 f=a['files']
 def sz(s):return sum(x[0] for p,x in f.items() if s in p)
 print(a['name'],a['v'],a['rep'],a['bytes'],sz('cache/'),sz('indexdb/'),sz('values.bin'),sz('timestamps.bin'),a['write']['feed'],a['write']['seconds'],a['write']['cpu'],a['query']['short'][0],a['query']['long'][0],a['check'].get('bitErr'),a['check'].get('timeErr'))
