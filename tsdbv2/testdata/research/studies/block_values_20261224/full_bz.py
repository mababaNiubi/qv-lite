from blocks import *
import array
def run_full(name):
    with open(probe.paths[name],'rb') as f:
        magic,n,N=struct.unpack('<4sIQ',f.read(16))
        assert magic==b'PAN1'
        for _ in range(n):f.read(int.from_bytes(f.read(2),'little'))
        rows=f.read()
    lines=[array.array('d') for i in range(n)]
    for sid,v in struct.iter_unpack('<8xId',rows):lines[sid].append(v)
    assert sum(map(len,lines))==N
    del rows
    c=Counter()
    for x in lines:
        t=[repr(v).encode() for v in x]
        assert all(probe.bits(float(s))==probe.bits(v) for s,v in zip(t,x))
        for k in (1024,4096):
            for j in range(0,len(t),k):
                c[k]+=12+bz(b'\n'.join(t[j:j+k])+b'\n\n')
                c[-k]+=1
    return [(name,k,N,c[-k],c[k]) for k in (1024,4096)]
if __name__=='__main__':
    with ProcessPoolExecutor(2) as ex, (here/'full_bz.csv').open('w') as out:
        print('panel,size,points,blocks,bytes',file=out)
        for rows in ex.map(run_full,['bdg','field']):
            for r in rows:print(*r,sep=',',file=out,flush=True)
