"""Reuse P4's real inputs, physical options, complete bit checks and window list."""
from pathlib import Path
import sys, tempfile, subprocess, json, hashlib
here=Path(__file__).resolve().parent
prev=here.parent/'run_layout_20261227'
sys.path.insert(0,str(prev))
from compare import q, source, b

out=Path('bin/audit/read_window_20261227')
out.mkdir(parents=True,exist_ok=True)
src=out/'verify.go'
exe=out/'verify.exe'
src.write_text(q.replace('f, e := os.Open(path)', '''
    if os.Args[4]=="hour" {opts=db.Options{}}
    opts.CompactFloats=mode=="write" && os.Args[5]=="on"
    f, e := os.Open(path)''').replace('pids[t/int64(opts.PartitionInterval)]','pids[t/int64(max(time.Hour,opts.PartitionInterval))]'))
subprocess.run(['go','build','-o',exe,src],check=True)
items={}
for name in ('room-jitter','near','noise','building-all','buoy','field','bdg'):
    with tempfile.TemporaryDirectory(dir=out) as d:
        path,hour=source(d,name)
        with open(path,'rb') as f:
            assert hashlib.file_digest(f,'sha256').hexdigest()==json.loads((prev/'inputs.json').read_text())['sha256'][name]
        for setting in (['off','on'] if hour else ['on']):
            root=Path(d)/setting
            def invoke(mode):
                return json.loads(subprocess.check_output([exe,mode,path,root,'hour' if hour else 'long',setting]))
            invoke('write')
            result=invoke('check')
            files=b.inventory(root)
            size=[sum(v[i] for k,v in files.items() if 'wal' not in k.lower()) for i in range(2)]
            prior=json.loads((prev/(('final_' if setting=='on' else 'base_')+name+'.json')).read_text())
            assert result['n']==result['visible']==prior['check']['visible']
            assert result['partitions']==result['parts']
            with_head=[sum(v[i] for k,v in files.items() if not k.endswith('.wal')) for i in range(2)]
            items[name+'/'+setting]=dict(check=result,total=size,previous=prior['total'],files=files,withHead=with_head)
            print(name,setting,result['visible'],size,prior['total'],flush=True)
(here/'verified.json').write_text(json.dumps(items,indent=2))
