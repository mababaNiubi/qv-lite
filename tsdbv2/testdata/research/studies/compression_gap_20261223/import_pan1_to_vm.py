import numpy as np, struct, json, gzip, urllib.request, time, sys
from pathlib import Path

def import_pan1(pan_path, url_base, metric='bdg', batch_series=32):
    p=Path(pan_path)
    with p.open('rb') as f:
        magic,ntags,rows=struct.unpack('<4sIQ',f.read(16))
        assert magic==b'PAN1'
        tags=[]
        for i in range(ntags):
            n=struct.unpack('<H',f.read(2))[0]; tags.append(f.read(n).decode('utf-8'))
        hdr=f.tell()
    print('open',p,'tags',ntags,'rows',rows,'hdr',hdr,flush=True)
    a=np.fromfile(p,dtype=np.dtype([('ts','<u8'),('sid','<u4'),('bits','<u8')]),count=rows,offset=hdr)
    ts=a['ts'].astype(np.int64); sid=a['sid'].astype(np.int64); vals=a['bits'].view(np.float64)
    # row order is time-major; stable sort by sid keeps ascending ts per series
    idx=np.argsort(sid, kind='stable')
    sid_s=sid[idx]; ts_s=ts[idx]; vals_s=vals[idx]
    counts=np.bincount(sid,minlength=ntags)
    offs=np.concatenate(([0],np.cumsum(counts)))
    print('sorted; ms aligned',float(np.mean(ts_s%10**6==0)),flush=True)
    sent=0; t0=time.time()
    for start in range(0,ntags,batch_series):
        end=min(start+batch_series,ntags)
        lines=[]
        for s in range(start,end):
            a0,a1=offs[s],offs[s+1]
            if a1<=a0: continue
            tsms=(ts_s[a0:a1]//1_000_000).tolist()
            vv=vals_s[a0:a1].tolist()
            obj={'metric':{'__name__':metric,'tag':tags[s]},'values':vv,'timestamps':tsms}
            lines.append(json.dumps(obj,separators=(',',':'),allow_nan=False))
        data='\n'.join(lines).encode()
        gz=gzip.compress(data, compresslevel=1)
        req=urllib.request.Request(url_base+'/api/v1/import',data=gz,method='POST',headers={'Content-Encoding':'gzip','Content-Type':'application/stream+json'})
        try:
            with urllib.request.urlopen(req,timeout=300) as r:
                if r.status!=204 and r.status!=200:
                    print('http',r.status,r.read()[:200]); sys.exit(1)
        except Exception as e:
            print('ERR',e); sys.exit(1)
        sent+=end-start
        print(f'imported series {end}/{ntags} rows={int(a1 if False else a1)} elapsed={time.time()-t0:.1f}s',flush=True)
    print('DONE series',ntags,'rows',rows,'elapsed',time.time()-t0)
    return rows

if __name__=='__main__':
    import_pan1(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv)>3 else 'bdg')
