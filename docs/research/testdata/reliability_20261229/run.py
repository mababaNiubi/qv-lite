from pathlib import Path
import os,sys,json,subprocess as sp
d=Path(__file__).resolve().parent
root=d.parents[3]
a=root/'_audit'/d.name
a.mkdir(exist_ok=True,parents=True)
e=root/'internal/engine'
test=sys.argv[1]
overlay=a/(test+'.json')
overlay.write_text(json.dumps({'Replace':{str(e/(test+'_test.go')):str(d/(test+'.go'))}}))
assert test in ('rolling','full','isolated')
with (d/(test+'.txt')).open('wb') as out:
    sp.run(['go','test','-overlay='+str(overlay),'./internal/engine','-run','^TestReliability','-count=1','-v','-timeout','15m'],cwd=root,env=dict(os.environ,GOMAXPROCS='4'),stdout=out,stderr=sp.STDOUT,check=True)
