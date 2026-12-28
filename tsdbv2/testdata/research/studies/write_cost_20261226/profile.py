import sys, pathlib, tempfile, subprocess as sp,re
h=pathlib.Path(__file__).parent.resolve()
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import a,b,driver
with tempfile.TemporaryDirectory() as td:
 t=pathlib.Path(td);b.build(t,'budget')
 s=(driver.h/'kernel.go.txt').read_text().replace('"time"','"time";"runtime/pprof"').replace('1024, 8192','1024').replace('true, false, false, true','false')
 s=s[:s.index('t := time.Now()')]+'''f,e:=os.Create(os.Args[2]);ck(e);ck(pprof.StartCPUProfile(f))
 for t:=time.Now();time.Since(t)<5*time.Second;{encode()}
 pprof.StopCPUProfile();ck(f.Close());_=json.Valid;_=bad;_=size
 }}}
 '''
 src=h/'meter.go';src.write_text(s)
 try:sp.run(['go','build','-overlay',t/'map.json','-o',t/'meter.exe',src],cwd=h,check=True)
 finally:src.unlink()
 for n in ['field','bdg']:
  sp.run([t/'meter.exe',a.path(n),t/'cpu'],check=True)
  out=sp.check_output(['go','tool','pprof','-top','-lines','-nodecount=100',t/'meter.exe',t/'cpu'],text=True)
  lines=[]
  for row in out.splitlines():
   r=re.search(r'([\w]+\.go):(\d+)',row)
   if r and (t/r[1]).exists():row+=' | '+(t/r[1]).read_text(encoding='utf8').splitlines()[int(r[2])-1].strip()
   lines.append(row)
  (h/(n+'.kernel.log')).write_text('\n'.join(lines),encoding='utf8')
