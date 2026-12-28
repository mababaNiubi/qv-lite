from pathlib import Path
import os,sys,json,tempfile,subprocess
here=Path(__file__).resolve().parent
old=here.parent/'integer_batch_20261224'
prev=here.parent/'low_bits_20261224'
base=here.parent/'block_values_20261224'
with tempfile.TemporaryDirectory() as tmp:
    tmp=Path(tmp)
    main=(old/'main.go').read_text().split('func main()')[0]
    for s in ['fmt','runtime','time','unsafe']:main=main.replace('"'+s+'"','')
    (tmp/'load.go').write_text(main)
    files={str(here/'load.go'):str(tmp/'load.go'),str(here/'codec.go'):str(old/'codec.go')}
    for f in ['fast','streams','split']: files[str(here/(f+'.go'))]=str(prev/(f+'.go'))
    overlay=tmp/'overlay.json'
    overlay.write_text(json.dumps(dict(Replace=files)))
    exe=tmp/'test.exe'
    subprocess.run(['go','build','-overlay',overlay,'-o',exe,*[Path(f) for f in files],*[here/(x+'.go') for x in sys.argv[2:]]],check=True)
    with (here/(('scatter_' if sys.argv[2]=='verify' else 'pool_' if sys.argv[2]=='main' else '')+sys.argv[1]+'.csv')).open('wb') as f:
        subprocess.run([exe,base,sys.argv[1],tmp],stdout=f,check=True)
    if (tmp/'cpu').exists():
        with (here/(sys.argv[1]+'.txt')).open('w') as f:subprocess.run(['go','tool','pprof','-top','-cum','-nodecount=25',exe,tmp/'cpu'],stdout=f,check=True)



