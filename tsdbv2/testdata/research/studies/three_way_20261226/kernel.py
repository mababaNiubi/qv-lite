from bench import *
with tempfile.TemporaryDirectory() as td:
 t=Path(td);b.build(t,'budget')
 k=(driver.h/'kernel.go.txt').read_text().replace('1024, 8192','1024')
 for v in ['m','v2']:
  p=h/'temp.go';p.write_text(k.replace('true, false, false, true','true, false, false, true' if v=='m' else 'false, false'))
  try:sp.run(['go','build',*(['-overlay',t/'map.json'] if v=='m' else []),'-o',t/(v+'.exe'),p],cwd=h,check=True)
  finally:p.unlink()
 for i,n in enumerate(sys.argv[1:]):
  out=[]
  for v in (['m','v2'] if i%2 else ['v2','m']):
   for r in map(json.loads,sp.check_output([t/(v+'.exe'),a.path(n)]).splitlines()):
    r['version']='vm' if r['vm'] else v;out.append(r)
  (h/(n+'.kernel.json')).write_text(json.dumps(out,indent=1));print(n,flush=True)
