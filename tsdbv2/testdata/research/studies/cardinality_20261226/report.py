from pathlib import Path
import json,sys
h=Path(__file__).parent
rows=['|组|接收秒|全程秒|CPU秒|基堆MiB|写峰MiB|批P99ms|首次段数|点/段|单点段%|短段点%|part关/开|重编/直搬点|文件B|分配B|WAL末B|系列B|数据B/点|库B/点|4点P50/P95|复查P50|整线点均|整线P50|','|'+'---|'*23]
for f in sorted(h.glob('[cs]*.json'),key=lambda p:(int(p.stem[1:]),p.stem[0])):
 d=json.loads(f.read_text());w=d['write'];q=d['check'];a=d['files'];N=w['first']
 def size(key='',i=0):return sum(z[i] for n,z in a.items() if key in n and ('wal' in key or '/wal/' not in n))
 k=int(f.stem[1:])
 assert size('SERIES')==16+21*(k+((N+100)//101 if f.stem[0]=='c' else 0))
 row=[f.stem,w['feed'],w['total'],w['cpu'],w['base']/2**20,w['peak']/2**20,w['p99']/1e6,w['runs'],N/w['runs'],100*w['singles']/w['runs'],100*w['tiny']/N,str(w['parts'])+'/'+str(q['parts']),str(w['merge'])+'/'+str(w['raw']),size(),size(i=1),size('/wal/'),size('SERIES'),size('.qvp')/N,size()/N,'/'.join(str(round(x,1)) for x in q['window'][:2]),q['again'][0],q['line'][2]/512,q['line'][0]]
 rows.append('|'+ '|'.join(str(round(x,3)) if isinstance(x,float) else str(x) for x in row)+'|')
print('\n'.join(rows));(h/'tables.md').write_text('\n'.join(rows)+'\n',encoding='utf8')
