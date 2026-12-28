import tempfile,subprocess,json,bz2,csv
from pathlib import Path
here=Path(__file__).resolve().parent
base=here.parent/'block_values_20261224'
old=here.parent/'compression_gap_20261223'
cc=Path('tsdbv2/internal/columncodec').resolve()
with tempfile.TemporaryDirectory() as folder:
    tmp=Path(folder)
    files={str(cc/f):str(old/'candidate'/f) for f in ['codec.go','float.go','frame_fallback.go']}
    for f in ['codec.go','arith.go']:files[str(here/f)]=str(base/f)
    files[str(here/'textfmt.go')]=str(old/'go_hybrid/textfmt.go')
    overlay=tmp/'overlay.json'
    overlay.write_text(json.dumps(dict(Replace=files)))
    exe=tmp/'compare.exe'
    subprocess.run(['go','build','-overlay',overlay,'-o',exe,*[here/f for f in ['main.go','codec.go','arith.go','textfmt.go']]],check=True)
    with (here/'timing.txt').open('w') as out:subprocess.run([exe,base,tmp],stdout=out,check=True)
    with (here/'profile.txt').open('w') as out:subprocess.run(['go','tool','pprof','-top','-cum','-nodecount=45',exe,tmp/'cpu'],stdout=out,check=True)
    with (tmp/'pairs').open('rb') as src,(here/'sizes.csv').open('w',newline='') as out:
        wr=csv.writer(out)
        wr.writerow('name size id rows variant raw zstd bz2'.split())
        while header:=src.readline():
            cols=header.decode().split()
            raw=src.read(int(cols[-2]))
            z=bz2.compress(raw)
            assert bz2.decompress(z)==raw
            wr.writerow(cols+[len(z)])
