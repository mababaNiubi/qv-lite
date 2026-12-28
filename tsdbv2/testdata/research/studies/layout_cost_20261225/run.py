from fused import fused
from mixed import mixed,edge
from pathlib import Path
import tempfile,subprocess,json,os,sys,ctypes
h=Path(__file__).resolve().parent
s=h.parent
c=Path('tsdbv2/internal/columncodec').resolve()
def build(tmp,v):
    rep={}
    def put(root,name,text):
        f=tmp/name
        f.write_text(text,encoding='utf8')
        rep[str(root/name)]=str(f)
    for name in ['codec','fast','streams','split']:
        src=s/('integer_batch_20261224' if name=='codec' else 'low_bits_20261224')/(name+'.go')
        put(c/'ib','ib_'+name+'.go','package ib'+src.read_text(encoding="utf8").split('package main')[1])
    put(c/'ib','api.go',"""package ib
type Encoder struct{ w worker; buf []byte }
func(e *Encoder) Append(dst []byte,x []uint64) []byte{
 e.w.s.predict=true
 e.buf,_=e.w.fast(e.buf,x,true)
 return append(append(dst,240),e.buf...)
}
func Restore(data []byte,x []uint64) bool{return restoreBlock(data,x)}
""")
    a=(c/'codec.go').read_text(encoding="utf8").replace('package columncodec','package columncodec\nimport "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec/ib"',1).replace('type Encoder struct {','type Encoder struct {\n batch *ib.Encoder')
    put(c,'codec.go',a.replace('start := len(dst)',"""if c.Kind==Float64 && c.Valid==nil && !options.Decimal {
 if e.batch==nil{e.batch=new(ib.Encoder)}
 out:=appendColumnHeader(dst,c.Kind,c.Rows(),1024,nil)
 for i:=0;i<c.Rows();i+=1024{out=e.batch.Append(out,c.Words[i:min(i+1024,c.Rows())])}
 if len(out)-len(dst)>maxBlockBytes{return dst,ErrColumn}
 return out,nil
 }
 start := len(dst)""",1)+'''
func readIB(r *reader,dst []uint64){
 if len(r.data)<12{r.bad=true;return}
 n:=int(r.data[4])+256*int(r.data[5])
 if n<12||n>len(r.data)||len(dst)>1024||!ib.Restore(r.take(n),dst){r.bad=true}
}
''')
    put(c,'numbers.go',(c/'numbers.go').read_text(encoding="utf8").replace('tag := mode(r.byte())','tag := mode(r.byte());if tag==240 && kind==Float64{readIB(r,dst);return}',1))
    put(c,'dense_decode.go',(c/'dense_decode.go').read_text(encoding="utf8").replace('> frameTicks {','> frameTicks && !(kind==Float64 && r.data[0]==240) {'))
    if v in ('win','fast','fused','cost','budget'):
        width=256
        put(c/'ib','choose.go',"""package ib
import "math"
func Choose(x []uint64)bool{
 if len(x)<128{return false}
 plainHits,wideHits:=0,0
 for i:=0;i<16;i++{
 word:=x[(2*i+1)*len(x)/32]
 v:=math.Float64frombits(word)*10000
 if !(v > -0x1p52 && v < 0x1p52){continue}
 t:=int64(math.Round(v))
 if restore(t,0)==word{plainHits++}
 if restore(t,wide)==word{wideHits++}
 }
 return max(plainHits,wideHits)>=8
}""")
        for name in ['ib_codec.go','ib_streams.go']:
            code=(tmp/name).read_text(encoding="utf8")
            i=code.index('for j := range f {',code.index('var lut [1024]byte'))
            j=code.index('}',i)+1
            put(c/'ib',name,code[:i]+"""if f==0{continue}
            seg:=lut[dist.start[i]:dist.start[i]+f]
            word:=uint64(i)*0x0101010101010101
            for len(seg)>=8{le.PutUint64(seg,word);seg=seg[8:]}
            for k:=range seg{seg[k]=byte(i)}"""+code[j:])
        def load(path):return path.read_text(encoding='utf-8-sig')
        src=load(tmp/'codec.go').replace('!options.Decimal {','!options.Decimal && ib.Choose(c.Words) {',1)
        src=src.replace('1024,nil',f'{width},nil').replace('i+=1024',f'i+={width}').replace('i+1024',f'i+{width}')
        if v=='fast':src=src.replace('ib.Choose(c.Words)','c.Rows()>256 && ib.Choose(c.Words)')
        put(c,'codec.go',src)
        put(c,'range_ib.go',load(h/'range.go.txt'))
        q=c.parent/'qvp'
        window=load(h/'window.go.txt')
        if v=='fast':
            window=window.replace('ts, rest, err := disk.DecodeTimeBlock','''if run.Rows<=256{
               col,err:=s.decodePartColumn(g.base,run,columncodec.Float64)
               if err!=nil{return err}
               visit(sid,s.TS,col)
               continue
            }
            ts, rest, err := disk.DecodeTimeBlock''')
        put(q,'window.go',window)
        put(q,'rowgroup_reader.go',load(q/'rowgroup_reader.go').replace('type Scratch struct {','type Scratch struct {\n window []uint64'))
        e=c.parent/'engine'
        put(e,'part_reader.go',load(e/'part_reader.go').replace('if err := r.visitColumns(group, true, sid, visit); err != nil {','''if p.kind==columncodec.Float64 {
            raw,err:=r.groupData(group);if err!=nil{return err}
            if err=qvp.FloatRange(raw,sid,start,end,visit,&r.buf.rows);err!=nil{return err}
            continue
        }
        if err := r.visitColumns(group, true, sid, visit); err != nil {'''))
        if v in ('fused','cost','budget'):
            fused(tmp,c,h,put,load,src)
            if v in ('cost','budget'):
                base,old=load(tmp/'api.go'),load(tmp/'ib_fast.go')
                from selector import apply
                apply(tmp,c,h,put,load)
                if v=='budget':
                    from budget import limit_work
                    limit_work(tmp,c,put,load,base,old)
    if os.getenv('TEST')=='check_price.go.txt' and os.getenv('PROPERTY')=='1':
        f=tmp/'ib_cost.go'
        code=load(f).replace('score := ans * 8','estAns=ans+1;estDirect=fixed+1;score := ans * 8').replace('best = j','estDirect=bytes+1;best = j').replace('if best == -1 {','plan=best;if forced{return b,false};if best == -1 {')
        put(c/'ib','ib_cost.go',code)
    if os.getenv('PROPERTY')=='1':
        (tmp/'property_test.go').write_text(load(h/os.getenv('TEST','property.go.txt')))
        subprocess.run(['go','test','-v',*tmp.glob('ib_*.go'),tmp/'api.go',tmp/'property_test.go'],check=True)
        return
    overlay=tmp/'map.json'
    overlay.write_text(json.dumps(dict(Replace=rep)))
    subprocess.run(['go','build',*(['-overlay',overlay] if v!='v2' else []),'-o',tmp/(v+'.exe'),h/'main.go'],check=True)
def inventory(root):
    import msvcrt
    get=ctypes.windll.kernel32.GetFileInformationByHandleEx
    out={}
    for f in root.rglob('*'):
        if f.is_file():
            a=(ctypes.c_longlong*3)()
            with f.open('rb') as fh:
                assert get(ctypes.c_void_p(msvcrt.get_osfhandle(fh.fileno())),1,ctypes.byref(a),24)
            assert a[1]==f.stat().st_size
            out[f.relative_to(root).as_posix()]=[a[1],a[0]]
    return out
def run(tmp,name,path,v,r):
    with tempfile.TemporaryDirectory(dir=tmp) as root:
        root=Path(root)/'fresh'
        rec=dict(panel=name,v=v,r=r)
        for mode in ['write','query','check']:
            cmd=[tmp/(v+'.exe'),mode,path,root]
            if mode=='write':
                import time
                high=[0,0,0]
                with subprocess.Popen(cmd,stdout=subprocess.PIPE) as p:
                    while p.poll() is None:
                        sizes=[0,0,0]
                        for f in root.rglob('*'):
                            try:
                                if f.is_file():
                                    sizes[0 if 'wal' in f.parts else 1 if f.suffix=='.qvp' else 2]+=f.stat().st_size
                            except FileNotFoundError:pass
                        high=list(map(max,high,sizes))
                        time.sleep(.05)
                    assert p.returncode==0
                    rec[mode]=json.load(p.stdout)
                rec['sample_max']=high
            else:rec[mode]=json.loads(subprocess.check_output(cmd))
            if mode=='write':rec['closed']=inventory(root)
        files=inventory(root)
        rec['files']=files
        rec['bytes'],rec['disk']=[sum(z[i] for k,z in files.items() if '/wal/' not in k) for i in range(2)]
        print(name,v,r,rec['bytes'],rec['write'],rec['check'],flush=True)
        with (h/os.getenv('OUTPUT','final.jsonl')).open('a') as out:print(json.dumps(rec),file=out)
os.environ['INPUT']=str(s/'block_values_20261224')
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    tmp=Path(td)
    versions=os.getenv("VERSIONS","v2,fused,cost").split(",")
    for v in versions:build(tmp,v)
    for r in range(int(os.getenv('START','0')),int(os.getenv('ROUNDS','1'))):
        for name in sys.argv[1:]:
            path=edge(tmp/'edge.bin') if name=='edge' else mixed(tmp/'mix.bin') if name=='mixed' else json.loads((s/'block_values_20261224'/(name+'.json')).read_text(encoding="utf8"))['path']
            for v in ((versions[r%3:]+versions[:r%3]) if len(versions)==3 and int(os.getenv('ROUNDS','1'))==3 else (versions if r%2==0 else versions[::-1])):run(tmp,name,path,v,r)














