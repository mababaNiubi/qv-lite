def limit_work(tmp,c,put,load,base,old):
    # Converting a single section may not remove a shared table.
    api=load(tmp/'api.go')
    oldsimple=base[base.index('func simple('):base.index('func fixedLayout(')]
    api+=oldsimple.replace('func simple(', 'func simpleShared(')
    put(c/'ib','api.go',api)
    a=load(tmp/'ib_fast.go')
    a=a.replace('if data,ok:=simple(','''if z.group>1{
          if data,ok:=simpleShared(s.q[:n],(hi-lo)/g,lo,g,b,mode);ok{return data,bill}
        }else if data,ok:=simple(''')
    start=old.index('if len(s.side)==0 && n>128')
    end=old.index('if len(b)+len(s.side)+4',start)
    a=a.replace('if len(s.side)==0{\n    if result,ok:=choose','if z.group>1{'+old[start:end]+'}else if len(s.side)==0{\n    if result,ok:=choose')
    assert 'if z.group>1{if len(s.side)' in a
    put(c/'ib','ib_fast.go',a)
