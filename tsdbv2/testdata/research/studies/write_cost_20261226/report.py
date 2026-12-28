import json
from pathlib import Path
h=Path(__file__).parent
out=['|库|版本|首编|重编|搬运|倍数|接收末待首编|接收末待重编|接收s|Flush增量s|Sync及Close增量s|总s|CPU秒|文件B|分配B|WAL末B|','|'+'---|'*16]
for p in sorted(h.glob('*.json')):
 a=json.loads(p.read_text());w=a['write'];e=w['end'];i=w['input']
 assert e[2]==a['check']['visible']==w['n'] and e[3]+e[4]==e[5]+e[6] and a['check']['parts']==a['check']['partitions']
 f=a['files'];out.append('|'+'|'.join(map(str,[*p.stem.split('.'),*e[2:5],round(1+e[3]/e[2],4),e[2]-i[2],e[3]-i[3],*[round(x,4) for x in (i[0],w['flush'][0]-i[0],e[0]-w['flush'][0],*e[:2])],a['size'],sum(z[1] for k,z in f.items() if '/wal/' not in k),sum(z[0] for k,z in f.items() if '/wal/' in k)]))+'|')
(h/'tables.md').write_text('\n'.join(out)+'\n',encoding='utf8')
