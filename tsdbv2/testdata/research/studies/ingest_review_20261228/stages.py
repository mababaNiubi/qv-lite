from run import h,out,env,sp,Path,json,run
import re
files={"table_ingest":"reserveBatch waitIngest","table_write":"ingestBlock appendBatch","table_wal":"appendWALBlock","table_flush":"sealLocked","table_commit":"commitMemtable publishFlush","table_flush_rows":"encodeMemtable","table_merge":"mergeOneStep"}
main=out/'stages.go'
main.write_text((h/'load.go').read_text().replace('m["total"] = time.Since(start).Seconds()','m["total"] = time.Since(start).Seconds();m["stageMS"]=db.ProbeSummary()'))
for key in 'AD':
    overlay=json.loads((out/('load'+key+'.json')).read_text())['Replace']
    for label,methods in files.items():
        src=str(Path('tsdbv2/internal/engine',label+'.go').resolve())
        data=Path(overlay.get(src,src)).read_text(encoding='utf8')
        for method in methods.split():
            data,n=re.subn('(?m)^func .*? '+method+r'\(.*?\).*?\{$',lambda z:z[0]+'\n defer probeFinish("'+method+'",probeClock())',data)
            assert n==1,(n,method)
        f=out/(key+label+'.go')
        f.write_text(data,encoding='utf8')
        overlay[src]=str(f)
    overlay[str(Path('tsdbv2/internal/engine/measure_probe.go').resolve())]=str(h/'clock.go.in')
    f=out/'exports.go'
    f.write_text('package tsdbv2\nimport "github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"\nvar ProbeSummary=engine.ProbeSummary')
    overlay[str(Path('tsdbv2/measure_exports.go').resolve())]=str(f)
    f=out/('stages'+key+'.json')
    f.write_text(json.dumps({'Replace':overlay}))
    sp.run(['go','build','-overlay',f,'-o',out/('stage'+key+'.exe'),main],env=env,check=True)
for key in ['A6','D6','D12','A12']:
    run('stage'+key,out/('stage'+key[0]+'.exe'),'s1000',['36000000',key[1:]+'000000','2'])
