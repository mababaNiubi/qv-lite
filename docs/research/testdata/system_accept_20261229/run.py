from pathlib import Path
import json,os,sys,subprocess as sp
d=Path(__file__).resolve().parent
root=d.parents[3]
a=root/'_audit'/d.name
a.mkdir(exist_ok=True,parents=True)
e=root/'internal/engine'
overlay=a/'overlay.json'
overlay.write_text(json.dumps({'Replace':{str(e/'accept_test.go'):str(d/'accept.go'),str(e/'rotation_test.go'):str(d/'rotation.go')}}))
sp.run(['go','test','-c','-overlay='+str(overlay),'-o',a/'check.exe','./internal/engine'],cwd=root,check=True)
for k in sys.argv[1:]:
 with (d/(k+'.txt')).open('wb') as out:
  sp.run([a/'check.exe','-test.run=^TestRotation$' if k=='rotation' else '-test.run=^TestSystemAcceptance$','-test.timeout=10m'],env=dict(os.environ,TMP=str(a),TEMP=str(a),GOMAXPROCS='4',CASE=k),stdout=out,stderr=sp.STDOUT,check=True)
