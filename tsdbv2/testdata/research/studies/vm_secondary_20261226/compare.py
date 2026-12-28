from driver import *
def bench(t,name,ver,rep):
 path=json.loads((Path(os.environ['INPUT'])/(name+'.json')).read_text())['path']
 root=t/f'{name}{ver}{rep}'
 r=dict(name=name,v=ver,rep=rep)
 for mode in ['write','query','check']:
    p=subprocess.run([t/(ver+'.exe'),mode,path,root],capture_output=True)
    if p.returncode:print(p.stderr.decode(errors='replace')[-1600:]);p.check_returncode()
    r[mode]=json.loads(p.stdout)
    if mode=='write':r['closed']=b.inventory(root)
 r['files']=b.inventory(root)
 for i,k in enumerate(['bytes','disk']):r[k]=sum(v[i] for f,v in r['files'].items() if '/wal/' not in f)
 print(name,ver,rep,r['bytes'],r['write']['seconds'],r['check'],flush=True)
 with (h/'runs.jsonl').open('a') as f:print(json.dumps(r),file=f)
 if ver=='budget' and rep==0:
    subprocess.run([t/'frame.exe',h/(name+'.frames.json'),*root.rglob('*.qvp')],check=True)
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    t=Path(td)
    build(t)
    for v in ('budget','v2'):b.build(t,v)
    subprocess.run(['go','build','-o',t/'frame.exe',h/'frame.go'],check=True)
    for name in sys.argv[1:]:
        for rep in range(2 if name in ['field','bdg'] else 1):
            for ver in (['vm','budget','v2'] if rep==0 else ['v2','budget','vm']):bench(t,name,ver,rep)
    dirs=[t/(n+'budget0') for n in sys.argv[1:] if n in ('field','bdg','hourly-strict')]
    if dirs:subprocess.run([sys.executable,'-B',h/'replay.py',*dirs],check=True)
