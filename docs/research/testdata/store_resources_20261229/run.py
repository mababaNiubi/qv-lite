from pathlib import Path
import json,os,sys,subprocess as sp
d=Path(__file__).resolve().parent
root=d.parents[3]
a=root/'_audit'/d.name
a.mkdir(exist_ok=True,parents=True)
e=root/'internal/engine'
src=(d/'probe.go').read_text(encoding='utf8')
src='\n'.join(x for x in src.splitlines() if '/wal"' not in x and 'wal.' not in x)
src=src.replace("case 'f':","case 'u':rate=0\n case 'f':")
src=src.replace('dir := t.TempDir()','if os.Getenv("GOV")=="on"{opts.MaxResidentTables=8;opts.StoreFrameCacheBytes=16<<20;opts.StoreMemtableBytes=128<<20}\n dir:=t.TempDir()')
p=a/'scale.go'
p.write_text(src,encoding='utf8')
overlay=a/'overlay.json'
overlay.write_text(json.dumps({'Replace':{str(e/'scale_test.go'):str(p),str(e/'fleet_test.go'):str(d/'fleet.go')}}))
sp.run(['go','test','-c','-overlay='+str(overlay),'-o',a/'check.exe','./internal/engine'],cwd=root,check=True)
for k in sys.argv[1:]:
 case,mode=k.split('_')
 test='TestFleet' if case=='fleet' else 'TestScale'
 r=sp.run([a/'check.exe','-test.run=^'+test+'$','-test.timeout=2m'],env=dict(os.environ,TMP=str(a),TEMP=str(a),GOMAXPROCS='4',GOV=mode,CASE=case),stdout=sp.PIPE,stderr=sp.STDOUT,timeout=150)
 (d/(k+'.txt')).write_bytes(r.stdout)
 print(r.stdout[:850],flush=True)
 r.check_returncode()
