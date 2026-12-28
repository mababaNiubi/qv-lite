import json
from pathlib import Path
h=Path(__file__).parent
rows=['|组|首段数|合并ms|重编点|搬运点|最终part|QVP B|库B|分配B|WAL末B|','|'+'---|'*10]
for p in sorted((h/'tier').glob('*.json')):
 a=json.loads(p.read_text());w=a['write'];f=a['files']
 assert w['first']==w['merge']+w['raw']==1000000 and w['parts']==a['check']['parts']==1
 def sz(i=0):return sum(z[i] for k,z in f.items() if '/wal/' not in k)
 row=[p.stem,w['runs'],round(w['mergeMS'],1),w['merge'],w['raw'],w['parts'],sum(z[0] for k,z in f.items() if k.endswith('.qvp')),sz(),sz(1),sum(z[0] for k,z in f.items() if '/wal/' in k)]
 rows.append('|'+ '|'.join(map(str,row))+'|')
print('\n'.join(rows));(h/'tier/tables.md').write_text('\n'.join(rows)+'\n',encoding='utf8')
for p in (h/'locality').glob('*.json'):
 a=json.loads(p.read_text());print(p.stem,a['check'])
