from pathlib import Path
from statistics import median
import json
h=Path(__file__).parent
def compare(file):
    rows={}
    for line in (h/file).read_text().splitlines():
        x=json.loads(line)
        c=x['check']
        assert c['visible']==x['write']['n']
        assert c['partitions']==x['query']['parts']==c['parts']==sum(k.endswith('.qvp') for k in x['files'])
        for i,k in enumerate(['bytes','disk']):assert x[k]==sum(f[i] for name,f in x['files'].items() if '/wal/' not in name)
        r=rows.setdefault(x['panel'],{}).setdefault(x['r'],{})
        assert x['v'] not in r
        r[x['v']]=x
    for name,rs in rows.items():
        for r in rs.values():
            assert len(r)==2
            for k in ['short','moving','long']:assert r['budget']['query'][k][2]==r['uni']['query'][k][2]
    return rows
data=compare('full.jsonl')
assert len(data)==13
assert all(len(rs)==(2 if name in ['field','bdg','hourly-mixed','hourly-strict'] else 1) for name,rs in data.items())
vs=['budget','uni']
def med(rs,fn,v):return median(fn(r[v]) for r in rs.values())
def table(title,keys):
    print('\n## '+title+'\n')
    print('|面板|'+'|'.join(k for k,f,fmt in keys)+'|')
    print('|---'+'|---:'*len(keys)+'|')
    for p,rs in data.items():
        def pair(fn,fmt):
            a,b=[med(rs,fn,v) for v in vs]
            if fmt=='=':return str(int(a))
            if fmt=='%':return f'{b/a-1:+.1%}'
            return ' / '.join(format(x,fmt) for x in [a,b])
        print('|'+'|'.join([p]+[pair(f,fmt) for k,f,fmt in keys])+'|')
size=lambda x:x['bytes']
sec=lambda x:x['write']['seconds']
print('# 整库对照\n\n左为上一轮保守版，右为统一区间版。同轮同机，双轮取两次中位，少量样本不作统计显著性判断。')
table('体积',[('轮次',lambda x:len(data[x['panel']]),'='),('点数',lambda x:x['check']['visible'],'='),('分区',lambda x:x['check']['parts'],'='),('字节',size,'.0f'),('变化',size,'%'),('B/点',lambda x:size(x)/x['check']['visible'],'.3f'),('分配 B',lambda x:x['disk'],'.0f')])
real=[rs for p,rs in data.items() if p not in ('mixed','edge')]
a,b=[sum(med(rs,size,v) for rs in real) for v in vs]
print(f'\n11 实测库合计 {a:,.0f} / {b:,.0f} B，变化 {b/a-1:+.2%}。')
table('写入与内存',[('时间 s',sec,'.3f'),('变化',sec,'%'),('CPU s',lambda x:x['write']['cpu'],'.3f'),('写峰值 MiB',lambda x:x['write']['peak']/2**20,'.1f'),('读峰值 MiB',lambda x:x['query']['peak']/2**20,'.1f')])
table('查询 µs',[(label+q,lambda x,k=k,i=i:x['query'][k][i]/1000,'.1f') for label,k in [('固定','short'),('多位置','moving'),('整线','long')] for i,q in enumerate(['P50','P95'])])
table('运行中按 50 ms 抽样峰值 MiB',[(k,lambda x,i=i:x['sample_max'][i]/2**20,'.3f') for i,k in enumerate(['WAL','所有 QVP 含回收前文件','其他'])])
