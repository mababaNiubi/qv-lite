from pathlib import Path
import subprocess as sp,sys,json,os
d=Path(__file__).resolve().parent
w=Path('_audit/codec30').resolve()
e=Path('tsdb/engine').resolve()
c=e.parent/'columncodec'
env=dict(os.environ,GOMAXPROCS='4',CGO_ENABLED='0',TMP=str(w),TEMP=str(w))
if 'build' in sys.argv:
 src=(d.parent/'system_accept_20261229/accept.go').read_text()
 src=src.replace('120, 2000000','6, 2000000').replace('apiH :=','''if os.Getenv("SIGNAL")=="walk" { value=func(i,j int)float64{return float64((i+17*j)%1000)/100} }
 if os.Getenv("SIGNAL")=="wide" { value=func(i,j int)float64{return float64((uint64(i*197+j*12347)*2654435761)%1000003)/1e6} }
 apiH :=''')
 src=src.replace('case "long":','case "long": if os.Getenv("SIGNAL")=="merge"{secs=11}').replace('check(d.CreateFloatTable(fmt.Sprint(j), 0))','precision:=0;if os.Getenv("SIGNAL")=="merge"{precision=2};check(d.CreateFloatTable(fmt.Sprint(j), precision))').replace('apiH :=','if os.Getenv("SIGNAL")=="merge"{value=func(i,j int)float64{x:=(i*23+j*17)%2000;return float64(min(x,2000-x)+i)/100}};apiH :=')
 (w/'stream.go').write_text(src)
 for label in 'AB':
  rep={str(e/'accept_test.go'):str(w/'stream.go')}
  if label=='A':
   for f in ['frame_scale.go','frame_ticks.go','tick_set.go','frame_ticks_merge.go']:
    p=w/('old_'+f)
    p.write_bytes(sp.check_output(['git','show','e5882b7:tsdb/columncodec/'+f]))
    rep[str(c/f)]=str(p)
  m=w/('stream'+label+'.json')
  m.write_text(json.dumps(dict(Replace=rep)))
  sp.run(['go','test','-c','-overlay',m,'-o',w/('stream'+label+'.exe'),'./tsdb/engine'],env=env,check=True)
else:
 for sig in sys.argv[1:]:
  for i,label in enumerate('ABBA'):
   out=d/(sig+str(i)+label+'.txt')
   with out.open('wb') as f:sp.run([w/('stream'+label+'.exe'),'-test.run=^TestSystemAcceptance$','-test.timeout=3m'],env=dict(env,CASE='long',SIGNAL=sig),stdout=f,stderr=sp.STDOUT,check=True)
   print(sig,label,[x[:110] for x in out.read_text().splitlines() if x.startswith(('T ','S ','drain '))][-3:],flush=True)
