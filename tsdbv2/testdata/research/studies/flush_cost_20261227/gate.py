from pathlib import Path
import tempfile,json,subprocess as sp
h=Path(__file__).resolve().parent
root=h.parents[3]/'internal'/'engine'
with tempfile.TemporaryDirectory() as d:
 t=Path(d);tc=t/'table_commit.go'
 tc.write_bytes((root/tc.name).read_bytes())
 s=(h/'run.py').read_text()
 exec(s[s.index('src=tc.read_text'):s.index(' tc.write_text')].replace('\n ','\n'))
 src=src.replace('barrier<-tbl.owner.journal.syncThrough(m.maxSeq)','if testGate!=nil{if err:=<-testGate;err!=nil{barrier<-err;return}};barrier<-tbl.owner.journal.syncThrough(m.maxSeq)').replace('walResult=<-barrier','if testReady!=nil{testReady<-true};walResult=<-barrier')
 tc.write_text(src+'\nvar testGate chan error;var testReady chan bool\n',encoding='utf8')
 f=t/'shared_checkpoint_test.go'
 f.write_text((root/f.name).read_text(encoding='utf8').replace('import (','import ("os";"os/exec";')+(h/'probe.txt').read_text(),encoding='utf8')
 (t/'map.json').write_text(json.dumps({'Replace':{str(root/x.name):str(x) for x in (tc,f)}}))
 with (h/'gate.log').open('wb') as out:
  sp.run(['go','test','-overlay',t/'map.json','-count=1','-timeout=30s','-v','-run','^Test(ManagedManifestCannotPassDurableWAL|BarrierProbe|SyncOnlyRestart)$','./tsdbv2/internal/engine'],stdout=out,stderr=sp.STDOUT,check=True)
