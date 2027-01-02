from pathlib import Path
import json

def overlay(root):
    files={}
    for unit,edits in {
        'table_flush':[
            ('tbl.flush.timing.sealed(wait0, blocked)','if blocked { studySpan("seal",wait0) };tbl.flush.timing.sealed(wait0, blocked)'),
            ('pids, err := tbl.commit(m)','pids, err := tbl.commit(m);studySpan("flush",start)'),
        ],
        'table_merge':[
            ('func (tbl *Table) waitMergeBackpressure(pids []uint64) error {','func (tbl *Table) waitMergeBackpressure(pids []uint64) error { defer studySpan("part",monotonicNanos())'),
        ],
        'table_publication':[
            ('_, err := tbl.publishedThrough()', 'defer studySpan("query",monotonicNanos());_, err := tbl.publishedThrough()')
        ],
        'table':[]
    }.items():
        p=Path('tsdb/engine',unit+'.go').resolve()
        s=p.read_text(encoding='utf8')
        for old,new in edits:
            assert s.count(old)==1
            s=s.replace(old,new)
        if unit=='table':
            s+="""
func studySpan(name string, start int64){
    d:=monotonicNanos()-start
    if d>=50000000 {println("STUDY",name,time.Now().UnixMicro(),d/1000)}
}
"""
        dest=root/p.name
        dest.write_text(s,encoding='utf8')
        files[str(p)]=str(dest)
    cfg=root/'overlay.json'
    cfg.write_text(json.dumps(dict(Replace=files)))
    return '-overlay='+str(cfg)