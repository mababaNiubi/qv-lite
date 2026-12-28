import json,statistics
from pathlib import Path
h=Path(__file__).parent
def load(n):return [json.loads(x) for x in (h/(n+'.jsonl')).read_text().splitlines()]
out=['# 查询与存储实测','','时间均为微秒，写入和 CPU 为秒。查询时间列为两轮各自 P50 的均值，另列 P95 均值，原始每轮见 JSONL。命中率为命中次数除访问次数。']
def head(s):
 out.extend(['','|'+'|'.join(s.split())+'|','|'+'---|'*len(s.split())])
def row(*xs):out.append('|'+'|'.join(map(str,xs))+'|')
def avg(z,k,i):return statistics.mean(x[k][i] for x in z)
def t(z,k):return '/'.join('%.1f'%(avg(z,k,i)/1000) for i in [0,1])
def hit(z,k,o=2):return '%.1f%%'%(100*avg(z,k,o)/(avg(z,k,o)+avg(z,k,o+1)))
a=load('random')
head('库 请求 MiB 预留 首轮P50/95 复查P50/95 换线P50/95 首轮命中 复查命中 换线命中 复查分配B/次')
for p in ['field','bdg']:
 for k in ['move','line']:
    for rv,mb in [(0,4),(0,16),(0,64),(1,4),(1,64)]:
        z=[x for x in a if (x['panel'],x['typ'],x['mb'],x['rv'])==(p,k,mb,rv)]
        assert len(z)==2
        row(p,k,mb,rv,*[t(z,i) for i in ('cold','repeat','new')],*[hit(z,i) for i in ('cold','repeat','new')],round(avg(z,'repeat',5)))
for prefix,label in [('','整帧直存'),('mix','混合帧')]:
 out+=['','## '+label]
 db=load(prefix+'db');a=load(prefix+'reads')
 head('库 方案 逻辑B 分配B B/点 WAL末态B 写入 CPU 写峰MiB 试验混合帧 拒绝损坏样本')
 for x in db:
    w=x['w'];di=x.get('di',x.get('direct'))
    row(x['n'],di,x['size'],x['disk'],round(x['size']/w['n'],4),sum(z[0] for k,z in x['files'].items() if '/wal/' in k),round(w['seconds'],3),round(w['cpu'],3),round(w['peak']/2**20,1),x.get('mixed',0),x.get('rejected',0))
 head('库 方案 缓存 固定P50/95 整线P50/95 移动P50/95 整线命中 移动命中 整线解压 移动解压 整线分配B/次 移动分配B/次')
 for p,di,c in dict.fromkeys((x['panel'],x['di'],x.get('c','normal')) for x in a):
    z=[x for x in a if (x['panel'],x['di'],x.get('c','normal'))==(p,di,c)]
    row(p,di,c,*[t(z,k) for k in ['short','long','moving']],*[hit(z,k,0) for k in ['lineCounts','moveCounts']],*[round(avg(z,k,i)) for i in [2,3] for k in ['lineCounts','moveCounts']])
head('库 仅低位ΔB 仅rANSΔB 合并ΔB 合并位置表B 合并抽出B')
for f in sorted(h.glob('*.split.json')):
 a=json.loads(f.read_text());row(f.name.split('.')[0],*[a.get(k,0) for k in ('lowDelta','ansDelta','bothDelta','bothHeader','bothExtract')])
(h/'tables.md').write_text('\n'.join(out)+'\n',encoding='utf8')
