from pathlib import Path
import json,os,subprocess,tempfile
here=Path(__file__).resolve().parent
old=here.parent/'compression_gap_20261223'
cc=Path('tsdbv2/internal/columncodec').resolve()
files={str(cc/f):str(old/'candidate'/f) for f in ['codec.go','float.go','frame_fallback.go']}
files[str(here/'paired_test.go')]=str(here/'paired.txt')
with tempfile.TemporaryDirectory() as tmp:
    previous=here.parent/"block_values_20261224"
    files[str(here/"arith_test.go")]=str(previous/"arith.go")
    code=(previous/"codec.go").read_text().replace("var le = binary.LittleEndian","var prevLE = binary.LittleEndian").replace("func encode(","func previousEncode(").replace("func decode(","func previousDecode(")
    copy=Path(tmp)/"previous.go"
    copy.write_text(code)
    files[str(here/"previous_test.go")]=str(copy)
    overlay=Path(tmp)/'overlay.json'
    overlay.write_text(json.dumps(dict(Replace=files)))
    env=dict(os.environ,REPO=str(Path.cwd()),INPUT_DIR=str(here.parent/'block_values_20261224'))
    output=subprocess.check_output(['go','test','-count=1','-vet=off','-v','-overlay',overlay,'-run','^TestPaired$','./'+here.relative_to(Path.cwd()).as_posix()],env=env)
    (here/'paired.log.txt').write_bytes(output)
    print(output.decode())
