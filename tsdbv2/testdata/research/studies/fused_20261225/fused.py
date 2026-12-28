def fused(tmp,c,h,put,load,src):
    put(c/'ib','api.go',load(h/'fuse.go.txt'))
    a=load(tmp/'ib_fast.go').replace('useRank bool)', 'useRank bool,z *section)')
    a=a.replace('if n >= 256 &&', '''if len(s.side)==0 {
        if data,ok:=simple(s.q[:n],(hi-lo)/g,lo,g,b,mode);ok{return data,bill}
    }
    if n >= 256 &&''',1)
    a=a[:a.index('// Trailer is read')]+'''
    if len(s.side)==0 && n>128{
      w:=bits.Len64(uint64((hi-lo)/g))
      fixed:=12+bill.Grid+1+(n*w+7)/8
      // Lower bound from literal bytes and the largest symbol frequency.
      if fixed<=len(b)+4+(n*5+7)/8{
        var peak uint32
        for _,f:=range h{peak=max(peak,f)}
        lower:=len(b)+4+n*max(0,bits.Len(uint(n)/uint(peak))-1)/8
        if fixed<=lower{
          return fixedLayout(s.q[:n],w,b[:12+bill.Grid],mode),bill
        }
      }
    }
    if len(b)+len(s.side)+4>=12+8*n{return raw(b,x)}
    z.hist=h
    copy(z.widths[:],s.widths[:n])
    z.side=len(s.side)
    b[1]=mode
    return append(b,s.side...),bill
}
'''
    put(c/'ib','ib_fast.go',a)
    a=load(tmp/'ib_codec.go')
    dec=a[a.index('func decode('):a.index('func verify(')]
    shared='''func readShared(data []byte,out []uint64,mode byte,sideSize int,dist *dist,lut *[1024]byte)bool{
    n:=len(out)
    end:=len(data)-sideSize
    p,side:=data[:end],data[end:]
    '''+dec[dec.index('if mode&plain'):dec.index('if len(p) < 8')]+'''
    if len(p)<4{return false}
    end:=PLACE
    '''+dec[dec.index('state := le.Uint32(p[end:])'):]
    put(c/'ib','ib_codec.go',a+shared.replace('end:=PLACE','end=len(p)-4'))
    a=src.replace(' && ib.Choose(c.Words)','').replace('256,nil','1024,nil').replace('i+=256','i+=1024').replace('i+256','i+1024')
    a=a[:a.index('func readIB(')]+'''
func readIB(r *reader,dst []uint64){
 if len(r.data)<2{r.bad=true;return}
 size:=int(r.data[0])+256*int(r.data[1]&127)
 if size<4||size-1>len(r.data){r.bad=true;return}
 p:=r.take(size-1)
 var block [16384]byte
 if len(p)+1>len(block){r.bad=true;return}
 block[0]=241;copy(block[1:],p)
 if !ib.Read(block[:size],len(dst),0,len(dst),dst){r.bad=true}
}
'''
    a+='func readLast(r *reader,tag byte,dst []uint64){if !ib.Last(tag,r.take(len(r.data)),dst){r.bad=true}}'
    put(c,'codec.go',a)
    for name in ['numbers.go','dense_decode.go']:
        code=load(tmp/name).replace('==240','==241')
        code=code.replace('if tag==241','if tag>=128 && tag<240 && kind==Float64{readLast(r,byte(tag),dst);return};if tag==241').replace('r.data[0]==241','(r.data[0]==241 || r.data[0]>=128 && r.data[0]<240)')
        put(c,name,code)
    put(c,'range_ib.go',load(h/'fused_range.go.txt'))

