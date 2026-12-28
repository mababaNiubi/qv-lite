# Read actual libbz2 Huffman symbols. Counts are before inverse BWT and inverse RLE1.
from collections import Counter
def inspect(z):
    b=''.join(format(x,'08b') for x in z)
    p=32
    def get(n):
        nonlocal p
        p+=n
        return int(b[p-n:p],2)
    c=Counter(bytes=len(z))
    while (magic:=get(48))==0x314159265359:
        get(32)
        assert get(1)==0
        get(24)
        n=sum(get(16).bit_count() for _ in range(get(16).bit_count()))
        order=list(range(get(3)))
        sel=[]
        for _ in range(get(15)):
            j=0
            while get(1):j+=1
            order.insert(0,order.pop(j))
            sel.append(order[0])
        tables=[]
        for _ in order:
            length=get(5)
            lens=[]
            for i in range(n+2):
                while get(1):length+=1-2*get(1)
                lens.append((length,i))
            table={}
            code=prev=0
            for l,i in sorted(lens):
                code<<=l-prev
                table[format(code,'0%db'%l)]=i
                code+=1
                prev=l
            tables.append((min(lens)[0],table))
        start=p
        weight=1
        for j in range(len(sel)*50):
            l,table=tables[sel[j//50]]
            while b[p:p+l] not in table:
                l+=1
                assert l<=20
            sym=table[b[p:p+l]]
            p+=l
            if sym==n+1:break
            if sym<2:
                c['zero']+=(sym+1)*weight
                weight*=2
                c['zeroBits']+=l
            else:
                weight=1
                c['nonzero']+=1
                c['nonzeroBits']+=l
        assert sym==n+1 and j//50+1==len(sel)
        c['payloadBits']+=p-start
    assert magic==0x177245385090 and 0<=len(b)-p-32<8
    return c
