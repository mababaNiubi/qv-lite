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
