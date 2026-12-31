import ctypes as ct


def sample(p):
    kernel = ct.windll.kernel32
    h = ct.c_void_p(int(p._handle))
    # PROCESS_MEMORY_COUNTERS_EX starts with two DWORDs followed by SIZE_T.
    if ct.sizeof(ct.c_size_t)!=8:
        raise RuntimeError("use 64-bit Python on Windows")
    mem = (ct.c_size_t*11)()
    mem[0]=ct.sizeof(mem)
    assert ct.windll.psapi.GetProcessMemoryInfo(h, ct.byref(mem), ct.sizeof(mem))
    ticks = [ct.c_ulonglong() for _ in range(4)]
    assert kernel.GetProcessTimes(h, *[ct.byref(t) for t in ticks])
    handles = ct.c_uint32()
    assert kernel.GetProcessHandleCount(h, ct.byref(handles))
    io = (ct.c_ulonglong*6)()
    assert kernel.GetProcessIoCounters(h, ct.byref(io))
    return dict(rss=mem[2], private=mem[9], handles=handles.value, cpu=(ticks[2].value+ticks[3].value)/1e7, written=io[4])
