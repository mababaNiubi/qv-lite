import os, subprocess as sp,json,tempfile,sys,hashlib,zipfile,io
from pathlib import Path
h=Path(__file__).resolve().parent
out=Path("bin/audit").resolve()/h.name
out.mkdir(parents=True,exist_ok=True)
old=out.parent/"resident_flush_20261227"
combo=out.parent/"read_window_20261227"/"combo.exe"
env=dict(os.environ,GOMAXPROCS='4',CGO_ENABLED='0')
def build(file,code,base):
    replace={}
    if base:
        arc=zipfile.ZipFile(io.BytesIO(sp.check_output(["git","archive","--format=zip","02a62dd","tsdbv2/internal","tsdbv2/tsdbv2.go"])))
        for f in arc.namelist():
            if not f.endswith(".go") or f.endswith("_test.go"):continue
            p=Path(f).resolve()
            if p.name in ("part_frame.go","manifest.go","table_merge.go"):continue
            text=arc.read(f).decode().replace("\r\n","\n")
            if p.name=="part_reader.go":
                cur=p.read_text(encoding='utf8')
                text=text.replace("raw   []byte","raw   []byte\n rawGen uint64")
                text=text[:text.index("if r.frame !=")]+cur[cur.index("if r.frame !="):cur.index("off, size := int(g.off)")]+text[text.index("off, size := int(g.off)"):]
            if text!=p.read_text(encoding='utf8'):
                tmp=out/"base"/f
                tmp.parent.mkdir(exist_ok=True,parents=True)
                tmp.write_text(text,encoding="utf8")
                replace[str(p)]=str(tmp)
    overlay=out/(code+".json")
    overlay.write_text(json.dumps({"Replace":replace}))
    sp.run(["go","build","-overlay",overlay,"-o",out/(code+".exe"),file],env=env,check=True)
def run(key,exe,arg,extra):
    with tempfile.TemporaryDirectory(dir=out) as d:
        def call(mode):
            return json.loads(sp.check_output([exe,d,arg,mode,*extra],env=env,timeout=150))
        call("seed")
        x=call("load")
        y=call("read")
        assert x["parts"]==y["parts"]
        raw=dict(key=key,exe=hashlib.sha256(exe.read_bytes()).hexdigest(),scenario=[arg,*extra],write=x,read=y)
        (h/(key+".json")).write_text(json.dumps(raw,indent=1) if 'pulseUS' not in x else json.dumps(raw,separators=(',',':')))
        print(key,*(round(x[k],3) for k in ["feed","total","cpu"]),x["parts"],x.get("p99"),x.get("lag"),x.get("readUS"),flush=True)
if __name__=="__main__":
    if sys.argv[1]=='burst':
        for name in 'AD':build(h/'original.go',name,name=='A')
        bins={'O':old/'base.exe','C':combo,'A':out/'A.exe','D':out/'D.exe'}
        for i,name in enumerate('OACDDCAOADDA'):
            run('burst'+str(i)+name,bins[name],'s1000',[])
    else:
        if sys.argv[1] in ('build','coarse'):
            for name in 'AD':build(h/('coarse.go' if sys.argv[1]=='coarse' else 'load.go'),'load'+name,name=='A')
        for task in sys.argv[2:]:
            pos,arg,n,rate,readers=task.split('_')
            run(task,out/('load'+pos[0]+'.exe'),arg,[n,rate,readers])
