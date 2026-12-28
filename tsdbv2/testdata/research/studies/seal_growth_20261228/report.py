from pathlib import Path
d=Path(__file__).resolve().parent
raw=d/'raw'
def read(key):
    lines=(raw/(key+'.txt')).read_text(encoding='utf-8-sig').splitlines()
    assert lines[-1]=='PASS'
    out={}
    for line in lines[:-1]:
        token,name,*v=line.split()
        if token=='ARCHIVE' or token=='PART':continue
        out.setdefault(name,{})[token]=list(map(int,v))
    return out
print('|输入|程序|发布 ms|排干 ms|CPU ms|累计分配 MiB|封表数|重编万点|峰值单表 MiB|整库 B|分配 B|B/点|首读 MiB|首读 P99 μs|并发 P99 μs|')
print('|'+'---|'*15)
for group in [['old7','old8','split1','split2'],['control5','control6','enabled5','enabled6'],['old3','old4','final1','final2'],['old5','old6','final3','final4'],['control3','control4','enabled3','enabled4']]:
    for name in read(group[0]):
        for key in group:
            data=read(key)[name]
            r=data['RESULT']
            cpu,merge,alloc,gc,pause=data['COST']
            length,space,wal,n=data['SIZE']
            assert r[8]<=128*2**20
            print('|'+ '|'.join(map(str,[name,key,r[11],r[13],cpu,round(alloc/2**20,1),r[0],r[4]/1e4,round(r[7]/2**20,2),length,space,round(length/n,3),round(data['READ'][0]/2**20,2),r[15],data.get('LIVE',[0,0,'-'])[2]]))+'|')



