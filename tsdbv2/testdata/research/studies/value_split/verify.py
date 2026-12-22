"""Run after timed trials. Verify source compatibility, version gates and correctness."""
import argparse
import io
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import zipfile
from build import BASE,HERE,SRC,env
from fields import sha

def checked(cmd,cwd,stdout=None):
    p=subprocess.run(cmd,cwd=cwd,env=env(),stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    if stdout is not None:
        stdout.write(" ".join(map(str,cmd))+"\n"+p.stdout.decode(errors="replace")+"\n")
        stdout.flush()
    elif p.returncode:print(p.stdout.decode(errors="replace"))
    p.check_returncode()
    return p.stdout
def verify(repo):
    with (HERE/"validation.txt").open("w",encoding="utf-8") as log:
        # The stock future-version test uses partVersion+1 (6). The research reader supports
        # 6 while homogeneous extents still write 5; keep the negative fixture a future version.
        orig=SRC/"tsdbv2/part_storage_test.go"
        old=orig.read_text(encoding="utf-8")
        if old.count("= partVersion + 1")!=1:raise ValueError("version fixture")
        patched=HERE/"_future_version_test.go"
        patched.write_text(old.replace("= partVersion + 1","= 7"),encoding="utf-8")
        overlay=HERE/"_future_version.json"
        overlay.write_text(json.dumps({"Replace":{str(orig):str(patched)}}),encoding="utf-8")
        for cmd in (["go","vet","-p=1","./tsdbv2","./tsdbv2/testdata/splitdiag"],
                    ["go","test","-p=1","-count=1","-overlay",str(overlay),"./internal/columncodec","./tsdbv2"],
                    ["go","test","-race","-p=1","-count=1","-timeout=30m","-overlay",str(overlay),"./tsdbv2"],
                    ["go","build","-p=1","./..."]):
            print(" ".join(cmd),flush=True)
            checked(cmd,SRC,log)
        archive=checked(["git","-c","safe.directory="+repo.as_posix(),"-C",str(repo),"archive","--format=zip",BASE],repo)
        with tempfile.TemporaryDirectory(prefix="stock-",dir=HERE) as td:
            folder=Path(td);base=folder/"src"
            with zipfile.ZipFile(io.BytesIO(archive)) as z:z.extractall(base)
            driver=base/"tsdbv2/testdata/stockcheck";driver.mkdir()
            shutil.copyfile(HERE/"stockcheck.go.in",driver/"main.go")
            shutil.copyfile(HERE/"driver/data.go",driver/"data.go")
            stock=folder/"stock.exe"
            checked(["go","build","-o",str(stock),"./tsdbv2/testdata/stockcheck"],base,log)
            def hashes(path):
                return {f.relative_to(path).as_posix():sha(f) for f in path.rglob("*.qvp")}
            for shape in ("sparse","ulp-ramp"):
                original=folder/(shape+"-stock");original.mkdir()
                checked([str(stock),"write",shape,str(original)],base,log)
                truth=hashes(original)
                if not truth:raise ValueError("missing original archives")
                for arm in ("v2","ordinal","dual"):
                    db=folder/(shape+"-"+arm);db.mkdir()
                    checked([str(HERE/"splitdiag.exe"),arm,shape,"capacity","512",str(db)],SRC)
                    actual=hashes(db)
                    compatible=arm=="v2" or shape=="ulp-ramp"
                    if (actual==truth)!=compatible:raise ValueError("archive identity")
                    cmd="verify" if compatible else "reject"
                    checked([str(stock),cmd,shape,str(db)],base,log)
                    if hashes(db)!=actual:raise ValueError("stock open modified an archive")
                    print(shape,arm,"byte-identical old format" if compatible else "version-gated split format",file=log)
        print("PASS",file=log)
if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("--repo",type=Path,required=True)
    verify(parser.parse_args().repo.resolve())
