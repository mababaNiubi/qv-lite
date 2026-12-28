from pathlib import Path
import json, subprocess,sys,os,tempfile
study=Path(__file__).resolve().parent
out=Path('bin/audit/read_window_20261227').resolve()
out.mkdir(exist_ok=True,parents=True)
overlay=out/'overlay.json'
overlay.write_text(json.dumps({'Replace':{str(Path('tsdbv2/internal/engine/window_probe_test.go').resolve()):str(study/'probe_test.go')}}))
def build(label):
    subprocess.run(['go','test','-overlay',overlay,'-c','-o',out/(label+'.exe'),'./tsdbv2/internal/engine'],check=True)
if __name__=='__main__':
    build(sys.argv[1])
    if sys.argv[1]=='base': sys.exit(0)
    with tempfile.TemporaryDirectory(dir=out) as db:
        for idx,label in enumerate(['base','base',sys.argv[1],sys.argv[1],'base']):
            env=dict(os.environ,AUDIT=db,BUILD_DB='1' if idx==0 else '',RESULT=str(out/f'{idx}.json'))
            subprocess.run([out/(label+'.exe'),'-test.run','^TestWindowAudit$'],env=env,check=True)
        (study/(sys.argv[1]+'.json')).write_text(json.dumps([json.loads((out/f'{i}.json').read_text()) for i in range(1,5)],indent=2))
