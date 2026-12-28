def mixed(path):
    import random,struct,math
    rng=random.Random(681753)
    with path.open('wb') as f:
        f.write(struct.pack('<4sIQ',b'PAN1',32,32*8192))
        for i in range(32):f.write(struct.pack('<H3s',3,('%03d'%i).encode()))
        for j in range(8192):
            for i in range(32):
                v=[rng.random(),round(rng.uniform(-100,100),2),math.sin(j/128+i),float(j%4096),rng.randrange(3),struct.unpack('<f',struct.pack('<f',rng.random()))[0],(-0.0 if j%2 else 0.0),1e99 if j%503==0 else j/100][i%8]
                f.write(struct.pack('<qId',1700000000000000000+j*1000000000,i,v))
    return path

def edge(path):
    import random,struct
    rng=random.Random(91452)
    lens=[31,127,128,129,255,256,257,511,512,513,1023,1024,1025,4097]*12
    with path.open('wb') as f:
        f.write(struct.pack('<4sIQ',b'PAN1',len(lens),sum(lens)))
        for i in range(len(lens)):f.write(struct.pack('<H3s',3,('%03d'%i).encode()))
        for j in range(max(lens)):
            for i,n in enumerate(lens):
                if j>=n:continue
                v=rng.randrange(-40000,40000)/100
                if i%4==1 and j>n//2:v=rng.random()
                if i%4==2 and j%17:v=0.
                w=struct.unpack('<Q',struct.pack('<d',v))[0]
                if i%4==3 and j%113==0:w=rng.choice([0x8000000000000000,0x7ff0000000000000,0x7ff8000000000042,1])
                f.write(struct.pack('<qIQ',1700000000000000000+j*1000000000,i,w))
    return path
