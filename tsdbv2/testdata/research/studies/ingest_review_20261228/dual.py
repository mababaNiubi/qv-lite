import sys
from run import h,out,env,sp,run
main=out/'dual.go'
main.write_text((h/'load.go').read_text().split("func main()")[0]+(h/'dual.txt').read_text())
for key in (sys.argv[1] if len(sys.argv)>1 else 'DA'):
    exe=out/('dual'+key+'.exe')
    sp.run(['go','build','-overlay',out/('stages'+key+'.json'),'-o',exe,main],env=env,check=True)
    run('dual'+key,exe,'mixed',[])
