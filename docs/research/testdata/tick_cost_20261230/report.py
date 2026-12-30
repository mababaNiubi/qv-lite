import json,statistics as st
from pathlib import Path
d=Path(__file__).resolve().parent
rows=[json.loads(line) for line in (d/'results.jsonl').read_text().splitlines()]
out=['按 A 改造前、B 第一阶段、C 优化版排列。实采两轮均值，合成各一轮，查询为各轮 512 次的分位数再取均值。','', '|输入|版|可见点|分区/Part|整库 B|分配 B|B/点|WAL B|接收/完整 万点每秒|写 CPU 秒|写/查峰值 MiB|固定/移动/整线 P50 微秒|固定/移动/整线 P95 微秒|','|---|---|---|---|---|---|---|---|---|---|---|---|---|']
for name in dict.fromkeys(i['name'] for i in rows):
 for label in 'ABC':
  x=[i for i in rows if i['name']==name and i['label']==label]
  if not x:continue
  def avg(fn):return st.mean(fn(i) for i in x)
  n=x[0]['check']['visible']
  assert all(i['check']['visible']==n==i['write']['n'] for i in x)
  size=avg(lambda i:i['bytes'])
  c=x[0]['check']
  vals=[name,label,n,str(c['partitions'])+'/'+str(c['parts']),round(size),round(avg(lambda i:i['disk'])),round(size/n,4),round(avg(lambda i:i['wal']))]
  vals+=['/'.join('%.1f'%(n/10000/avg(lambda i:i['write'][k])) for k in ['feed','seconds']),round(avg(lambda i:i['write']['cpu']),3),'/'.join('%.1f'%(avg(lambda i:i[k]['peak'])/1048576) for k in ['write','query'])]
  vals+=['/'.join('%.2f'%(avg(lambda i:i['query'][k][j])/1000) for k in ['short','moving','long']) for j in [0,1]]
  out.append('|'+'|'.join(map(str,vals))+'|')
(d/'tables.md').write_text('\n'.join(out)+'\n',encoding='utf8')
