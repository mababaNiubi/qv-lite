from pathlib import Path
import os,sys,tempfile,subprocess
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here.parent/'unified_20261226'))
import bench as b
with tempfile.TemporaryDirectory() as td:
 t=Path(td)
 b.driver.build(t,'budget')
 (t/'u.go').write_text(b.source('round.go.txt'))
 (t/'near_test.go').write_text((here/'near.go.txt').read_text(encoding='utf-8-sig'))
 os.environ['ROOT']=os.getcwd()
 out=subprocess.check_output(['go','test','-v','-run','TestNear',*t.glob('ib_*.go'),t/'api.go',t/'u.go',t/'near_test.go'],text=True)
 print(out)
 (here/('sample.csv' if os.getenv('SAMPLE') else 'results.csv')).write_text('\n'.join(x for x in out.splitlines() if ',' in x)+'\n')

