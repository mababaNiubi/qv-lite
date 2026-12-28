def apply(tmp,c,h,put,load):
    put(c/'ib','ib_cost.go',load(h/'cost.go.txt'))
    api=load(tmp/'api.go')
    api=api.replace('n, side int','group int\n n, side int').replace('z.n = len(v)','z.group=k;z.n = len(v)')
    api=api.replace('switch mode &^ wide {','if mode &^ (wide|ranked)==73{return unpackDirect(p,out,mode,lo,g,len(out),0)};switch mode &^ wide {')
    api=api.replace('changes := 0','''sparse:=1+uv(uint64(q[0]))
    fixed:=1+(width*n+7)/8
    cheap:=0
    ''').replace('changes++','''if sparse<fixed{sparse+=1+uv(uint64(q[i]))}
    cheap+=bits.Len64(uint64(d<<1)^uint64(d>>63))''')
    api=api.replace('changes*4 < n/2 && (changes+1)*(2+width/7) < (width*n+7)/8','sparse<fixed && sparse*8<=cheap+64')
    api=api.replace('if n <= 128 {','''// Avoid a second scan when even a single-byte stream is too expensive.
    // Proxy for sequential payload = sum of widths plus 1 bit/symbol.
    target:=min(8*(len(b)-12+fixed),cheap+n+8*(len(b)-12+9))
    aligned:=target+min(target/8,32)
    if 8*(n-1)<=aligned {''').replace('if ok {','if ok && (sv(first)+n-1)*8<=aligned {').replace('if span*step <= 65535 {','if span*step<=65535 && ((span*step<=255 && (n+1)*8<=aligned) || (2*n+1)*8<=aligned) {')
    api=api.replace('if n > 128 && width > 3 {','if fixed*8>cheap+64 {')
    put(c/'ib','api.go',api)
    a=load(tmp/'ib_fast.go')
    i=a.index('if len(s.side)==0 && n>128')
    j=a.index('if len(b)+len(s.side)+4',i)
    a=a[:i]+'''if len(s.side)==0{
    if result,ok:=choose(s.q[:n],(hi-lo)/g,lo,g,mode,bill.Grid,b,&h,z.group,&set,k);ok{return result,bill}
    }
    '''+a[j:]
    put(c/'ib','ib_fast.go',a)
    rng=load(h/'fused_range.go.txt').replace('|| r.data[0] != 241 {','|| r.data[0] < 128 {',1)
    i=rng.index('var words [256]uint64')
    j=rng.index('return buf, true, nil',i)
    rng=rng[:i]+'''if !ib.Window(r.data[0],r.data[1:],n-i,max(0,a-i),buf[max(0,i-a):]){return nil,true,ErrFormat}
    '''+rng[j:]
    put(c,'range_ib.go',rng)
    q=c.parent/'qvp'
    put(q,'window.go',load(h/'window.go.txt').replace('if a == 0 {','if cap(u)<=4096 {'))
    # Select rank only if the approximate coordinate saving pays the mask.
    a=a.replace('var set [100]byte','useRank=useRank && n*bits.Len64(uint64((hi-lo)/g))>104;var set [100]byte').replace('if useRank && n >= 128 {','if useRank {')
    a=a.replace('if n >= 256 &&','if k>0 && n*rankBits[k]<=104*256{k=0};if n >= 256 &&')
    put(c/'ib','ib_fast.go',a)


