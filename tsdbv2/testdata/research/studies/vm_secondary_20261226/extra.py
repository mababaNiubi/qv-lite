from driver import *
import driver
from compare import bench
with tempfile.TemporaryDirectory() as td:
 t=Path(td)
 if 'index' in sys.argv:
    driver.src=driver.src.replace('opts:=storage.OpenOptions{','opts:=storage.OpenOptions{DisablePerDayIndex:true,')
    build(t);(t/'vm.exe').rename(t/'vmGlobal.exe')
    for name in ('field','bdg'):bench(t,name,'vmGlobal',0)
 if 'kernel' in sys.argv:
    b.build(t,'budget')
    p=h/'meter.go';p.write_text((h/'kernel.go.txt').read_text())
    try:subprocess.run(['go','build','-mod=mod','-overlay',t/'map.json','-o',t/'kernel.exe',p],cwd=h,check=True)
    finally:p.unlink()
    for name in ['hourly-strict','field','bdg','building-all','parking']:
        path=json.loads((Path(os.environ['INPUT'])/(name+'.json')).read_text())['path']
        out=subprocess.check_output([t/'kernel.exe',path],text=True)
        (h/(name+'.kernel.json')).write_text(json.dumps(list(map(json.loads,out.splitlines())),indent=1))
        print(name,flush=True)
