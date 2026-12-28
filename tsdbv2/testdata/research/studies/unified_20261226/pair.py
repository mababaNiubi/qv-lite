from pathlib import Path
import tempfile,os,random,struct,bench
h=Path(__file__).resolve().parent
def make(root):
    rng=random.Random(31275491)
    m=127;n=1931
    ds=[rng.randint(2,4096) for i in range(m)]
    with (root/'divide.bin').open('wb') as a,(root/'multiply.bin').open('wb') as b:
        for f in [a,b]:
            f.write(struct.pack('<4sIQ',b'PAN1',m,m*n))
            for i in range(m):f.write(struct.pack('<H3s',3,('%03d'%i).encode()))
        diff=0
        for j in range(n):
            for i,d in enumerate(ds):
                x=rng.randrange(-100000,100001)
                u=x/d
                v=x*(1.0/d)
                diff+=u!=v
                for f,value in [(a,u),(b,v)]:f.write(struct.pack('<qId',1700000000000000000+j*1000000000,i,value))
        print('points',m*n,'different',diff,'distinct denominators',len(set(ds)),flush=True)
if __name__=='__main__':
    with tempfile.TemporaryDirectory() as td:
        t=Path(td)
        make(t)
        bench.build(t)
        os.environ['OUTPUT']=str(h/os.getenv('PAIR','pair.jsonl'))
        for name in ('divide','multiply'):
            for v in ('budget','uni'):bench.driver.run(t,name,t/(name+'.bin'),v,0)
