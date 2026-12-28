from probe import *
def measure(name):
    groups,chosen,series,rng,N=load(name)
    out=[]
    for g in chosen:
        c=Counter()
        for i in g:
            a=[v for t,v in series[i]]
            ordered=sorted(set(a))
            ranks={v:j for j,v in enumerate(ordered)}
            tok={v:repr(abs(v)).split('e')[0].replace('.','').lstrip('0') or '0' for v in ordered}
            for key in ('orig','shuffle'):
                if key=='shuffle':random.Random(2412+i).shuffle(a)
                for x,y in zip(a,a[1:]):
                    if x==y:continue
                    c[key]+=1
                    if 100*abs(ranks[x]-ranks[y])<=len(ordered)-1:c[key+'Near']+=1
                    if len(tok[x])>=2 and tok[x][:2]==tok[y][:2]:c[key+'Prefix']+=1
                    if len(tok[x])>=2 and tok[x][-2:]==tok[y][-2:]:c[key+'Suffix']+=1
        out.append(dict(c))
    return out
if __name__=='__main__':
    data={}
    for name in paths:
        data[name]=measure(name)
        (here/'distance.json').write_text(json.dumps(data,indent=1))
