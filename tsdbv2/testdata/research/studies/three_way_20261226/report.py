from pathlib import Path
import json,statistics as st,sys
h=Path(__file__).parent
ns=['field','bdg','hourly-strict','building-all','parking']
vs=['v2','m','vm'];R=[];totals={v:[0]*8 for v in vs}
def row(*xs): R.append('|'+'|'.join(str(round(x,3)) if isinstance(x,float) else str(x) for x in xs)+'|')
def table(title,cols):
 R.append('\n## '+title+'\n');row(*cols.split());row(*['---']*len(cols.split()))
def dbs():
 for n in ns:
  for v in vs:
   p=h/(n+'.'+v+'.json')
   if p.exists():
    a=json.loads(p.read_text())
    if 'check' in a:yield n,v,a,a['write']
table('文件与回读','面板 引擎 可见点 文件B 分配B B/点 WAL末B VM缓存B VM索引B 位差点 最大绝对差')
for n,v,a,w in dbs():
 c=a['check'];f=a['files'];assert w['n']==c['visible'] and c.get('timeErr',0)==w.get('subms',0)==0
 if v!='vm':assert c['parts']==c['partitions']
 def size(i=0,key=None):return sum(z[i] for k,z in f.items() if ('/wal/' not in k if key==None else key in k))
 N=c['visible'];B=size();err=c.get('bitErr',0)
 row(n,v,N,B,size(1),B/N,size(key='/wal/'),size(key='cache/'),size(key='indexdb/'),err,format(c.get('maxAbs',0),'.4g'))
 for i,x in enumerate([N,B,size(1),err,w['feed'],w['seconds'],w['cpu'],w['allocated']]):totals[v][i]+=x
table('各面板独立建库求和','引擎 点数 文件B 分配B 位差点 接收s 全程s CPU秒 累计分配B')
for v,t in totals.items():row(v,*t)
table('连续写入与查询工作集','面板 引擎 接收s 全程s 接收M点/s 全程M点/s CPU秒 每批P50ms P99ms 最大ms 写峰MiB 窗峰MiB 线峰MiB 累计分配MiB')
for n,v,a,w in dbs():
 b=sorted(w['batch']);assert len(b)==(w['n']+4095)//4096
 row(n,v,w['feed'],w['seconds'],w['n']/1e6/w['feed'],w['n']/1e6/w['seconds'],w['cpu'],*[b[i]/1e6 for i in (len(b)//2,len(b)*99//100,-1)],*[p/2**20 for p in [w['peak'],a['normal']['window']['peak'],a['normal']['line']['peak'],w['allocated']]])
table('查询 P50/P95 微秒，末两列为每请求分配字节','面板 引擎 策略 窗首 窗复 滑动 线首 线复 滑动分配 线复分配')
counts={}
for n,v,a,w in dbs():
 for k in ['normal','off','orig','origOff']:
  if k not in a:continue
  l=[a[k][ty][ph] for ty in ['window','line'] for ph in (['first','again','slide'] if ty=='window' else ['first','again'])]
  seq=[(u['ops'],u['count']) for u in l];assert seq==counts.setdefault(n,seq)
  row(n,v,k,*['%.1f/%.1f'%(u['p50']/1e3,u['p95']/1e3) for u in l],l[2]['alloc'],l[4]['alloc'])
table('M 帧请求字节每次，未计目录与文件系统','面板 策略 窗首 窗复 滑动 线首 线复')
for n,v,a,w in dbs():
 if v=='m':
  for k in ['normal','off','orig','origOff']:
   l=[a[k][ty][ph] for ty in ['window','line'] for ph in (['first','again','slide'] if ty=='window' else ['first','again'])]
   if k in ('off','origOff'):assert all(x['hits']==x['run']==0 for x in l)
   row(n,k,*[round(x['read']/x['ops']) for x in l])
table('单线程每1024点分块，ns/点，两轮均值','面板 引擎 编码 解码 值载荷B 位差点')
for n,v,a,w in dbs():
 p=h/(n+'.kernel.json')
 if not p.exists():continue
 l=[x for x in json.loads(p.read_text()) if x['version']==v]
 assert len(l)==2 and l[0]['payload']==l[1]['payload']
 row(n,v,*[st.mean(x[k] for x in l)*1e9/w['n'] for k in ('encode','decode')],l[0]['payload'],l[0]['bad'])
(h/'tables.md').write_text('\n'.join(R)+'\n',encoding='utf8')
print(len(list(dbs())),totals)
table('四线热点与反序重建，256次查询','面板 引擎 接收s 全程s CPU秒 窗P50µs 窗P95µs 线P50µs 线P95µs 窗峰MiB 线峰MiB')
for n in ns[:2]:
 for v in vs:
  p=h/(n+'.'+v+'.hot.json')
  if not p.exists():continue
  a=json.loads(p.read_text());w=a['write'];c=a['check']
  ref=json.loads((h/(n+'.'+v+'.json')).read_text())
  assert c['visible']==w['n']==ref['check']['visible'] and c.get('bitErr',0)==ref['check'].get('bitErr',0) and not c.get('timeErr',0)
  if v!='vm':assert c['parts']==c['partitions']
  z=[a[k]['again'] for k in ('window','line')]
  assert all(x['ops']==256 for x in z)
  if v=='m':assert all(x['miss']==0 for x in z)
  assert counts.setdefault(n+'hot',[x['count'] for x in z])==[x['count'] for x in z]
  row(n,v,w['feed'],w['seconds'],w['cpu'],*[x[k]/1000 for x in z for k in ('p50','p95')],*[a[k]['peak']/2**20 for k in ('window','line')])
table('写入阶段拆分，按批次原序四等分，各段为写接口累计耗时秒，排除输入解析','面板 引擎 轮次 第一段 第二段 第三段 第四段 末尾刷盘合并关闭s 批P99ms 写峰MiB')
for n,v,a,w in dbs():
 if n not in ns[:2]:continue
 for k in ('','hot.'):
  p=h/(n+'.'+v+'.'+k+'json')
  if not p.exists():continue
  w=json.loads(p.read_text())['write'];s=w['batch'];l=len(s)
  row(n,v,2 if k else 1,*[sum(s[i*l//4:(i+1)*l//4])/1e9 for i in range(4)],w['seconds']-w['feed'],sorted(s)[l*99//100]/1e6,w['peak']/2**20)
table('VM 在不同统计边界下的落盘文件 B','面板 刷合关闭后 查询和核验关闭后 扣缓存后 仅时间和值')
for n,v,a,w in dbs():
 if v!='vm':continue
 f=a['files'];values=[k.split('/')[2] for k in f if k.endswith('/values.bin')]
 assert len(values)==len(set(values)) and values
 row(n,sum(x[0] for x in a['closed'].values()),sum(x[0] for x in f.values()),sum(x[0] for k,x in f.items() if not k.startswith('cache/')),sum(x[0] for k,x in f.items() if k.endswith(('values.bin','timestamps.bin'))))
(h/'tables.md').write_text('\n'.join(R)+'\n',encoding='utf8')
