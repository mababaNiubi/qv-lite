from report import *
from statistics import median
def table(title,header,lines):
 return ['## '+title,'','|'+header+'|','|'+'---|'*(header.count('|')+1)]+['|'+'|'.join(map(str,row))+'|' for row in lines]+['']
def pct(v,b):return round(100*(v/b-1),2)
A,B,C,D=[],[],[],[]
for which in ['sample','full']:
    data=load(which);final=load('cond_'+which);prior=base(which)
    for name,c in prior.items():
        a,b,v=data[name,'false'],data[name,'true'],final[name,'true']
        n=c['n']
        assert a['n']==b['n']==v['n']==n and v['bytes']<=b['bytes']
        if which=='sample' and name in ('field','bdg'):continue
        keys='header grid mask table ans low repair raw'.split()
        assert sum(v[k] for k in keys)==v['bytes']
        A.append([name,n,v['blocks'],*[round(x/n,4) for x in (c['b'],a['bytes'],b['bytes'],v['bytes'],c['bz'],c['whole'])],pct(v['bytes'],c['b']),pct(v['bytes'],c['bz']),pct(v['bytes'],c['whole'])])
        B.append([name,v['bytes'],*[v[k] for k in keys],v['wide'],v['constant'],v['ranked']])
        C.append([name,a['bytes'],b['bytes'],v['bytes'],pct(b['bytes'],a['bytes']),pct(v['bytes'],b['bytes'])])
timing=defaultdict(list)
for l in (here/'paired.log.txt').read_text().splitlines():
 if 'ns/pt' in l:
    x=l.split()
    timing[x[1]].append(float(x[4]))
for name,v in timing.items():D.append([name,*v,median(v)])
lines=table('独立值块 B/点及相对变化','面板|点|块|上轮 B|仅公约数|加尾数|最终|同块文本|长流文本|对上轮 %|对同块 %|对长流 %',A)+table('实测字节和路径覆盖（最后三列为点数）','面板|总 B|头|基准与步长|掩码|表|rANS|低位|修复|原始|扩宽点|常量点|压密点',B)+table('开关对照 B','面板|仅公约数|加尾数|再加条件修复|尾数变化 %|修复变化 %',C)+table('同进程 683962 点交错编码 ns/点','方案|轮一|轮二|轮三|中位',D)
(here/'tables.md').write_text('\n'.join(lines),encoding='utf8')
