from profile_reads import *
def changed(a,wide,split):
 i=a.index('func readShared(')
 head,a=a[:i],a[i:]
 if wide:
    i=a.index('var used uint');k=a.index('for i := range out',i)
    a=a[:i]+'bit:=0\n'+a[k:]
    a=a.replace('end < pos','end < (bit+7)/8')
    i=a.index('var z uint32');k=a.index('q +=',i)
    a=a[:i]+"""
    var z uint32
    if w!=0{
      size:=int(w)-1
      j:=bit>>3
      if j>end{return false}
      // Four final state bytes always follow the streams.
      x:=uint64(le.Uint32(p[j:]))
      if size>25 && j<end{x|=uint64(p[j+4])<<32}
      top:=uint32(1)<<size
      z=top|uint32(x>>(bit&7))&(top-1)
      bit+=size
    }
    """+a[k:]
    a=a.replace('pos != end || state != low || acc != 0','(bit+7)/8 != end || state != low || (bit&7!=0 && p[end-1]>>(bit&7)!=0)')
 if split:
    a=a.replace('t := lo + int64(v)*int64(g)\n\t\tout[i] = restore(t, mode)','''out[i]=uint64(lo + int64(v)*int64(g))
    }
    for i,v:=range out{
        t:=int64(v);out[i]=restore(t,mode)''')
    assert 'for i,v:=range out' in a
 return head+a
def test(t):
 (t/'reg_test.go').write_text((b.h/'test_cost.go.txt').read_text())
 return subprocess.check_output(['go','test','-v',*t.glob('ib_*.go'),t/'api.go',t/'reg_test.go'],text=True)
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    t=Path(td);b.build(t,'budget')
    p=t/'ib_codec.go';base=p.read_text()
    k=(d/'kernel.go.txt').read_text().replace('[]int{1024, 8192}','[]int{1024}').replace('[]bool{true, false, false, true}','[]bool{false}')
    k=k.replace('decode(false)','for range 4{decode(false)}').replace('time.Since(t).Seconds()}','time.Since(t).Seconds()/4}')
    src=d/'measure.go';src.write_text(k)
    try:
        for i in range(4):
            p.write_text(changed(base,i&1,i&2))
            (h/f'test{i}.log').write_text(test(t))
            go('go','build','-mod=mod','-overlay',t/'map.json','-o',t/f'k{i}.exe',src,cwd=d)
    finally:src.unlink()
    for n in ['field','bdg']:
        for i in [0,1,2,3,3,2,1,0]:
            x=json.loads(subprocess.check_output([t/f'k{i}.exe',path(n)]))
            print(n,i,x['decode'],flush=True)
            with (h/'kernel.jsonl').open('a') as f:print(json.dumps(dict(panel=n,mode=i,**x)),file=f)
