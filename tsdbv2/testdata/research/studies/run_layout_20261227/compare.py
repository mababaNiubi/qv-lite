from pathlib import Path
import sys
s=Path('tsdbv2/testdata/research/studies')
sys.path.insert(0,str(s/'three_way_20261226'))
from bench import q,b,a
import json, subprocess, tempfile, struct, random, math
here=Path(__file__).parent
out=Path('bin/audit/run_layout_20261227')
out.mkdir(parents=True,exist_ok=True)
def source(d,name):
    default=name in ('near','noise')
    if default:
        path=Path(d)/'points.bin'
        rand=random.Random(732)
        with path.open('wb') as f:
            f.write(struct.pack('<4sIQ',b'PAN1',128,128*8192))
            for i in range(128):
                f.write(struct.pack('<H4s',4,('%04d'%i).encode()))
            for t in range(8192):
                for i in range(128):
                    x=rand.uniform(-1000,1000)
                    if name=='near':
                        x=(i*1000+round(600*math.sin(t/100))+int(x/100))/100
                        if t%7: x=math.nextafter(x,math.inf if t%3 else -math.inf)
                    f.write(struct.pack('<qId',t*100000000,i,x))
    else:
        path=a.path(name)
        default=name=='room-jitter'
    return path,default

if __name__=='__main__':
    label=sys.argv[1]
    exe=out/(label+'.exe')
    src=out/'main.go'
    src.write_text(q.replace('f, e := os.Open(path)','if len(os.Args)>4 { opts=db.Options{} }; '+('opts.CompactFloats=true; ' if label in ('final','enabled') else '')+'f, e := os.Open(path)').replace('pids[t/int64(opts.PartitionInterval)]','pids[t/int64(max(time.Hour,opts.PartitionInterval))]'))
    if '--reuse' in sys.argv:
        sys.argv.remove('--reuse')
    else:
        subprocess.run(['go','build','-o',exe,src],check=True)
    for name in sys.argv[2:]:
        with tempfile.TemporaryDirectory(dir=out) as d:
            root=Path(d)/'db'
            path,default=source(d,name)
            results={k:json.loads(subprocess.check_output([exe,k,path,root]+(['default'] if default else []))) for k in ('write','check','query')}
            files=b.inventory(root)
            results['files']=files
            results['total']=[sum(v[j] for k,v in files.items() if 'wal' not in k.lower()) for j in (0,1)]
            (here/(label+'_'+name+'.json')).write_text(json.dumps(results,indent=2))
            print(label,name,results['total'],results['write']['cpu'],results['check']['parts'],results['check']['partitions'],flush=True)
