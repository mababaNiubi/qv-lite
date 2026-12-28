import json,statistics
from pathlib import Path
h=Path(__file__).resolve().parent
names=['field','bdg','hourly-strict','building-all','parking']
lines=['# 同机结果','']
def table(names):
 lines.extend(['','|'+'|'.join(names.split())+'|','|'+'---|'*len(names.split())])
def row(*xs):lines.append('|'+'|'.join(map(str,xs))+'|')
runs=[json.loads(a) for a in (h/'runs.jsonl').read_text().splitlines()]
runs=[a for a in runs if not (a['name']=='hourly-strict' and a['rep']==1)]
runs.sort(key=lambda a:(names.index(a['name']),a['rep']))
table('库 引擎 轮 文件B 分配B B/点 WAL末态B VM缓存B VM索引库B VM值B VM时间B 误差点 最大绝对差')
for a in runs:
 f=a['files'];c=a['check'];assert c['n']==c['visible'] and not c.get('timeErr') and not c.get('subms')
 def size(s):return sum(z[0] for k,z in f.items() if s in k)
 row(a['name'],a['v'],a['rep'],a['bytes'],a['disk'],round(a['bytes']/c['n'],4),size('/wal/'),size('cache/'),size('indexdb/'),size('values.bin'),size('timestamps.bin'),c.get('bitErr',0),format(c.get('maxAbs',0),'.4g'))
table('库 引擎 轮 输入s 总写s CPU秒 百万点/s 写峰MiB 查询峰MiB 64点P50/P95μs 移动P50/P95μs 整线P50/P95μs')
for a in runs:
 w=a['write'];q=a['query']
 def lat(k):return '/'.join(str(x/1000) for x in q[k][:2])
 row(a['name'],a['v'],a['rep'],*(round(x,3) for x in [w['feed'],w['seconds'],w['cpu'],w['n']/1e6/w['seconds'],w['peak']/2**20,q['peak']/2**20]),lat('short'),lat('moving'),lat('long'))
table('库 帧数 原始B 现有B 固定默认B 固定快档B 快档增量/库 默认关内CRC节省B 默认90%回退增量B')
for p in names:
 a=json.loads((h/(p+'.frames.json')).read_text());base=next(x['bytes'] for x in runs if x['name']==p and x['v']=='budget')
 row(p,a['frames'],a['raw'],a['actual'],a['default']['size'],a['fast']['size'],format((a['fast']['size']-a['actual'])/base,'.2%'),a['default']['size']-a['noCRC']['size'],a['default']['gate']-a['default']['size'])
table('库 方案 编码ms 解压ms 现解压帧数 加门槛解压帧数 加门槛额外B 加门槛解压ms')
for p in names:
 f=h/(p+'.replay.json')
 if not f.exists():continue
 a=json.loads(f.read_text())
 for k in ['current','fast']:
    x,y=a[k+'1'],a[k+'2']
    if k=='current':assert x['all']['size']==a['actual']
    row(p,k,round((x['enc']+y['enc'])*500,2),round((x['all']['dec']+y['all']['dec'])*500,2),x['all']['reads'],x['gate']['reads'],x['gate']['size']-x['all']['size'],round((x['gate']['dec']+y['gate']['dec'])*500,2))
table('库 引擎 块上限 块数 值载荷B 编码ms 解码ms 位差')
for p in names:
 f=h/(p+'.kernel.json')
 if f.exists():
    for a in json.loads(f.read_text()):row(p,'vm' if a['vm'] else 'budget',a['width'],a['blocks'],a['payload'],round(a['encode']*1000,2),round(a['decode']*1000,2),a['bad'])
(h/'tables.md').write_text('\n'.join(lines)+'\n',encoding='utf8')
