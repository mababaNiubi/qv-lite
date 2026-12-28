from pathlib import Path
import tempfile,os,random,struct,bench
h=Path(__file__).resolve().parent
def make(root):
    rng=random.Random(39002417)
    m=127;n=1931
    ds=[rng.randint(2,4096) for i in range(m)]
    with (root/'divide.bin').open('wb') as a,(root/'multiply.bin').open('wb') as b,(root/'mixedops.bin').open('wb') as c:
        for f in [a,b,c]:
            f.write(struct.pack('<4sIQ',b'PAN1',m,m*n))
            for i in range(m):f.write(struct.pack('<H3s',3,('%03d'%i).encode()))
        diff=0
        for j in range(n):
            for i,d in enumerate(ds):
                x=rng.randrange(-100000,100001)
                u=x/d
                v=x*(1.0/d)
                diff+=u!=v
                for f,value in [(a,u),(b,v),(c,u if (i+j)%2 else v)]:f.write(struct.pack('<qId',1700000000000000000+j*1000000000,i,value))
        print('points',m*n,'different',diff,'distinct denominators',len(set(ds)),flush=True)
if __name__=='__main__':
    with tempfile.TemporaryDirectory() as td:
        t=Path(td)
        make(t)
        os.environ['OUTPUT']=str(h/os.getenv('PAIRED','fresh.jsonl'))
        for version in ['first','round']:
            os.environ['ROUNDSET']='1' if version=='round' else '0'
            bench.build(t)
            (t/'uni.exe').replace(t/(version+'.exe'))
            for name in ('divide','multiply','mixedops'):
                if version=='first':bench.driver.run(t,name,t/(name+'.bin'),'budget',0)
                bench.driver.run(t,name,t/(name+'.bin'),version,0)
