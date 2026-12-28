from pathlib import Path
import sys,os,json,subprocess,tempfile
h=Path(__file__).resolve().parent
d=h.parent/'vm_secondary_20261226'
sys.path.insert(0,str(d))
from driver import b
os.environ.update(GOTOOLCHAIN='go1.27.4',CGO_ENABLED='0',GOMAXPROCS='4')
def path(n):return json.loads((Path(os.environ['INPUT'])/(n+'.json')).read_text())['path']
def go(*a,**kw):subprocess.run(list(a),check=True,**kw)
def prof(t,name,exe,*args):
 p=t/(name+'.prof');os.environ['PROF']=str(p)
 go(exe,*args,stdout=subprocess.DEVNULL)
 for opt in ['-top']:

    with (h/(name+opt.split('=')[0]+'.log')).open('wb') as out:go('go','tool','pprof','-nodecount=35',opt,exe,p,stdout=out)
def query(t,n,v,mode):
 return json.loads(subprocess.check_output([t/(v+'.exe'),mode,path(n),t/n]))
def compileq(t,v,main):
 p=h/'q.go';p.write_text(main)
 try:go('go','build','-overlay',t/'map.json','-o',t/(v+'.exe'),p)
 finally:p.unlink()
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    t=Path(td);b.build(t,'budget')
    a=(d/'kernel.go.txt').read_text().replace('"time"','"time";"runtime/pprof"').replace('[]int{1024, 8192}','[]int{1024}').replace('[]bool{true, false, false, true}','[]bool{os.Args[2]=="vm"}')
    a=a[:a.index('t := time.Now()')]+'''file,e:=os.Create(os.Getenv("PROF"));ck(e);ck(pprof.StartCPUProfile(file))
    for start:=time.Now();time.Since(start)<4*time.Second;{decode(false)}
    pprof.StopCPUProfile();ck(file.Close());_=json.Valid;_=size;_=bad
    }
    }
    }
    '''
    p=d/'pr.go';p.write_text(a)
    try:go('go','build','-mod=mod','-overlay',t/'map.json','-o',t/'meter.exe',p,cwd=d)
    finally:p.unlink()
    for v in ('vm','budget'):prof(t,v,t/'meter.exe',path('field'),v)
    a=(b.h/'main.go').read_text().replace('"time"','"time";"runtime/pprof"')
    a=a.replace('assert(len(ws) > 0)','''if k!=int(os.Args[4][0]-48){continue}
    f,e:=os.Create(os.Getenv("PROF"));ck(e);ck(pprof.StartCPUProfile(f));defer f.Close();defer pprof.StopCPUProfile()
    startProfile:=time.Now()''').replace('i < len(ws)+512','i < len(ws)+512 || time.Since(startProfile)<4*time.Second')
    compileq(t,'q',a)
    print(query(t,'field','budget','write'),flush=True)
    print(query(t,'field','budget','check'),flush=True)
    for name,k in [('line','1'),('moving','2')]:prof(t,name,t/'q.exe','query',path('field'),t/'field',k)

