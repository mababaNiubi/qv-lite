from pathlib import Path
import tempfile,subprocess
h=Path(__file__).resolve().parent
with tempfile.TemporaryDirectory() as t:
    files=[]
    for name in ('codec','streams','fast','split','probe'):
        src=(h/'probe.go.txt' if name=='probe' else h.parent/('integer_batch_20261224' if name=='codec' else 'low_bits_20261224')/(name+'.go'))
        path=Path(t)/(name+'.go')
        path.write_text('package main'+src.read_text(encoding='utf-8-sig').split('package main')[1],encoding='utf8')
        files.append(path)
    with (h/'probe.csv').open('wb') as out:subprocess.run(['go','run',*files,h.parent/'block_values_20261224'],stdout=out,check=True)
