from pathlib import Path
import statistics as st
d=Path(__file__).resolve().parent
a=d/'raw'
fields={'RESULT':'commits parts final merges recode runs single peak budget pressure slots pub flush end cold p99 warm w99 size','COST':'cpu merge alloc gc pause','LIVE':'count live tail wait','SIZE':'length disk wal points','READ':'read raw'}
def load(path):
 r={}
 for l in path.read_text(encoding='utf8').splitlines():
  if not l or l.split()[0] not in fields:continue
  k,n,*v=l.split()
  r.setdefault(n,{}).update(zip(fields[k].split(),map(int,v),strict=True))
 return r
out=['|场景|版|B/点|文件 B|分配 B|发布/刷出/排干 ms|CPU ms|写预算/单表峰 MiB|分配总量 MiB|Part 生成→剩余|合并万点/ms|首读 MiB|首读 P50/P99 μs|复读 P50/P99 μs|并发 QPS/P99 μs/尾部等待 %|','|'+'---|'*15]
for name in ['sustain','million','revisit','medium','mixed','control','hot','parallel','new']:
 for v in 'AB':
  samples=[load(a/(v+i+'.txt')).get(name) for i in (['long','long2'] if name=='sustain' else '12') if (a/(v+i+'.txt')).exists()]
  samples=[x for x in samples if x and 'pub' in x]
  if not samples:continue
  r={k:st.mean(s[k] for s in samples) for k in samples[0]}
  def f(keys,m=1):return '/'.join(str(round(r[k]/m)) for k in keys.split())
  live=str(round(st.mean(s['count']*1000/s['pub'] for s in samples)))+'/'+f('tail wait') if 'count' in r else '-'
  out.append('|'+ '|'.join([name,v,"%.3f"%(r['length']/r['points']),f('length'),f('disk'),f('pub flush end'),f('cpu'),f('budget peak',2**20),f('alloc',2**20),f('parts final').replace('/','→'),f('recode',10000)+'/'+f('merge'),'%.2f'%(r['read']/2**20),f('cold p99'),f('warm w99'),live])+'|')
print('\n'.join(out))

