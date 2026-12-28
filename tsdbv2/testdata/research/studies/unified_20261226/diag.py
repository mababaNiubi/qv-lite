import bench as b
from pathlib import Path
import tempfile,os,subprocess
with tempfile.TemporaryDirectory() as td:
    t=Path(td)
    b.driver.build(t,'budget')
    a=b.source('uni.go.txt')
    a=a.replace('d := propose(x, wide)','d := propose(x, wide);if testVariant==2{d=10000}')
    a=a.replace('num := cum[j] - cum[i]','''if testVariant==3 && i!=0 && b!=65{continue}
            if testVariant==4 && i!=j-1{continue}
            num := cum[j] - cum[i]''')
    assert a.count('testVariant')==3
    (t/'universe.go').write_text(a+'\nvar testVariant int\n')
    (t/'u_test.go').write_text(b.source('test.go.txt'))
    (t/'diag_test.go').write_text(b.source('diag.go.txt'))
    os.environ['ROOT']=os.getcwd()
    subprocess.run(['go','test','-v','-run','TestContrast',*t.glob('ib_*.go'),t/'api.go',t/'universe.go',t/'u_test.go',t/'diag_test.go'],check=True)
