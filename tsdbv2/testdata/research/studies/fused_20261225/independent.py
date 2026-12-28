"""Hold integer layouts, run sizes, group index and outer frames fixed.
Move the frequency table from the group to each ordinary rANS section."""
def independent(code):
    i=code.index('if total != 0 {')
    j=code.index('for i := 0; i < k;',i)
    table=code[i:j].replace('normalize(&h, total)','normalize(&z.hist, z.n)').replace('uint64(h[i])','uint64(z.hist[i])')
    code=code[:i]+code[j:]
    code=code.replace('dst = binary.AppendUvarint(dst, uint64(z.side))',table+'dst = binary.AppendUvarint(dst, uint64(z.side))')
    i=code.index('if shared {')
    j=code.index('var tmp [256]uint64',i)
    table=code[i:j]
    code=code[:i]+code[j:]
    return code.replace('side, m := binary.Uvarint(v)','p:=v\n'+table+'v=p\nside, m := binary.Uvarint(v)')

