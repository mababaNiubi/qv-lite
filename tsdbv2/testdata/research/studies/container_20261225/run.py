from mixed import mixed
from pathlib import Path
import tempfile,subprocess,json,os,sys,ctypes
h=Path(__file__).resolve().parent
s=h.parent
c=Path('tsdbv2/internal/columncodec').resolve()
def build(tmp):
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
    overlay=tmp/'map.json'
    overlay.write_text(json.dumps(dict(Replace=rep)))
    for v in ['v2','ib']:
        subprocess.run(['go','build',*(['-overlay',overlay] if v=='ib' else []),'-o',tmp/(v+'.exe'),h/'main.go'],check=True)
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
with tempfile.TemporaryDirectory() as td:
    tmp=Path(td)
    build(tmp)
    for r in range(int(os.getenv('START','0')),int(os.getenv('ROUNDS','1'))):
        for name in sys.argv[1:]:
            path=mixed(tmp/'mix.bin') if name=='mixed' else json.loads((s/'block_values_20261224'/(name+'.json')).read_text(encoding="utf8"))['path']
            for v in (['v2','ib'] if r%2==0 else ['ib','v2']):run(tmp,name,path,v,r)





