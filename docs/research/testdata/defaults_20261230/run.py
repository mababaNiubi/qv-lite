from pathlib import Path
import os,sys,subprocess as sp,json
d=Path(__file__).resolve().parent
root=d.parents[3]
e=root/'internal/engine'
a=root/'_audit'/d.name
a.mkdir(parents=True,exist_ok=True)
if sys.argv[1]=='build':
    label=sys.argv[2]
    src=(d.parent/'system_accept_20261229/accept.go').read_text()
    src=src.replace('secs = 60','secs = 5').replace('case "long":','case "long","near": secs=5').replace('120, 2000000','120, 4000000')
    src=src.replace('apiH :=','if mode=="near"{base:=value;value=func(i,j int)float64{return math.Nextafter(base(i,j),math.Inf(1))}};apiH :=')
    src=src.replace('if mode == "over" || mode == "noise" {\n\t\t\t\t\tstamp','{\n\t\t\t\t\tstamp')
    src=src.replace('var rows int64','var rows int64;var readNS int64').replace('a, e := d.QueryFloat("0", name, 0, math.MaxInt64)','before:=monotonicNanos();a, e := d.QueryFloat("0", name, 0, math.MaxInt64);readNS+=monotonicNanos()-before').replace('var length, alloc','fmt.Println("read_us",readNS/1000);var length, alloc')
    if label=='steady':
        src=src.replace('120, 4000000','120, 2000000').replace('secs = 5','secs = 10').replace('secs=5','secs=10')
    if label=='fixed':
        src=src.replace('for l := 0; l < 2; l++ {','for range 1 {').replace('for k := l;', 'for k := 0;').replace('k += 2 {','k++ { l:=k%2;').replace('check(d.WriteFloatBatch("0", b))','check(d.WriteFloatBatch("0", b));if (k+1)%1000==0{check(d.Flush("0"))}')
    p=a/'driver.go'
    p.write_text(src)
    replace={str(e/'accept_test.go'):str(p)}
    if label in ('steady','fixed'):
        code=(e/'part_store.go').read_text(encoding='utf8').replace('import (','import ("os";',1).replace('if !s.valueOptions.Decimal {','if !s.valueOptions.Decimal && os.Getenv("REFERENCE")!="A" {')
        assert 'REFERENCE' in code
        (a/'steady.go').write_text(code,encoding='utf8')
        replace[str(e/'part_store.go')]=str(a/'steady.go')
    if label=='A':
        code=(e/'part_store.go').read_text()
        assert 'columncodec.RepairFrameTicks' in code
        (a/'base.go').write_text(code.replace('columncodec.RepairFrameTicks','columncodec.FrameTicks'))
        replace[str(e/'part_store.go')]=str(a/'base.go')
    overlay=a/'overlay.json'
    overlay.write_text(json.dumps({'Replace':replace}))
    sp.run(['go','test','-c','-overlay='+str(overlay),'-o',a/(label+'.exe'),'./internal/engine'],cwd=root,check=True)
else:
    for name in sys.argv[1:]:
        label,mode=name[0],name[2:]
        env=dict(os.environ,TMP=str(a),TEMP=str(a),GOMAXPROCS='4',CASE=mode,REFERENCE=label)
        with (d/(name+'.txt')).open('wb') as out:
            sp.run([a/('fixed.exe' if name[1]=='5' else 'steady.exe' if name[1] in '34' else label+'.exe'),'-test.run=^TestSystemAcceptance$','-test.timeout=5m'],env=env,stdout=out,stderr=sp.STDOUT,check=True)
