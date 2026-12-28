import json,pathlib
h=pathlib.Path(__file__).parent
lines=['|负载|写点|分区/Part|合并次数|合并点次|跨Part同线点|其中短段点|重复键|需拆Run点|','|---|---:|---:|---:|---:|---:|---:|---:|---:|']
detail=['|负载|层|单元可拼/总计|可拼点|合并点占比%|写点占比%|可拼B/总B|两端不拆线点|','|---|---|---:|---:|---:|---:|---:|---:|']
def row(*v):return '|'+'|'.join(map(str,v))+'|'
for f in sorted(h.glob('*.json')):
 w,c,inv=json.loads(f.read_text());n=w.get('n',w.get('first'))
 a=list(map(json.loads,f.with_suffix('.jsonl').read_text().splitlines()))
 m=sum(x[0][0][1] for x in a)
 lines.append(row(f.stem,n,str(c.get('partitions',1))+'/'+str(c['parts']),len(a),m,*[sum(x[i] for x in a) for i in range(1,5)]))
 for i,label in enumerate(['Part','Frame','Group','Run']):
  if not m:continue
  k,r,b,z,t,y,l,_=[sum(x[0][i][j] for x in a) for j in range(8)]
  assert r==m
  detail.append(row(f.stem,label,f'{z}/{k}',t,round(100*t/m,3),round(100*t/n,3),f'{y}/{b}',l))
s='\n'.join(lines+['']+detail);print(s);(h/'tables.md').write_text(s+'\n',encoding='utf8')
