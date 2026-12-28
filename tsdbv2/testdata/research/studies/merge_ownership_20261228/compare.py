from pathlib import Path
import json, subprocess as sp, tempfile, sys, hashlib, os
h=Path(__file__).resolve().parent
prev=h.parent/'ingest_review_20261228'
out=Path("bin/audit").resolve()/h.name
out.mkdir(parents=True,exist_ok=True)
env=dict(os.environ,GOMAXPROCS='4',CGO_ENABLED='0')
tasks={'dense':['s1000','36000000','6000000','2'],'single':['s1000','36000000','6000000','0'],'mixed':['mixed'],'churn':['c1000000','4000000','200000','2']}
for arg in sys.argv[1:]:
    v=arg[0]
    case=arg[1:].rstrip('0123456789')
    if not case:
        dual=out/'dual.go'
        dual.write_text((prev/'load.go').read_text().split('func main()')[0]+(prev/'dual.txt').read_text().replace('m["stageMS"]=db.ProbeSummary()',''),encoding='utf8')
        for name,src in [('multi',dual),('load',prev/'load.go')]:
            sp.run(['go','build','-o',out/(v+name+'.exe'),src],env=env,check=True)
        continue
    exe=out/(v+('multi' if case=='mixed' else 'load')+'.exe')
    a=tasks[case]
    with tempfile.TemporaryDirectory(dir=out) as d:
        def call(phase):
            return json.loads(sp.check_output([exe,d,a[0],phase,*a[1:]],env=env,timeout=200))
        call('seed')
        x,y=call('load'),call('read')
        assert x['parts']==y['parts'] and (y['checks']==512 if case=='mixed' else y['window'][2]==2048)
        assert x['stats']['Seals']['Rows']==(120000000 if case=='mixed' else int(a[1]))
        (h/(arg+'.json')).write_text(json.dumps(dict(exe=hashlib.sha256(exe.read_bytes()).hexdigest(),write=x,read=y),separators=(',',':')))
        print(arg,x['feed'],x['total'],x['cpu'],x['batchUS'],x['readUS'],flush=True)
