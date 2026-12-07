"""Resume the frozen matrix, with an external liveness log for long Windows replays."""
import ctypes
from ctypes import wintypes
import json
from pathlib import Path
import subprocess
import time
from build import HERE
from run import run

class IOCounters(ctypes.Structure):
    _fields_=[(n,ctypes.c_uint64) for n in ("read_calls","write_calls","other_calls","read_B","write_B","other_B")]
def stats(pid):
    kernel=ctypes.WinDLL("kernel32",use_last_error=True)
    kernel.OpenProcess.restype=wintypes.HANDLE
    h=kernel.OpenProcess(0x1000,False,pid)
    if not h:return {}
    try:
        times=[ctypes.c_uint64() for _ in range(4)]
        io=IOCounters()
        if not kernel.GetProcessTimes(wintypes.HANDLE(h),*[ctypes.byref(v) for v in times]):return {}
        kernel.GetProcessIoCounters(wintypes.HANDLE(h),ctypes.byref(io))
        return dict(cpu_s=(times[2].value+times[3].value)/1e7,read_B=io.read_B,write_B=io.write_B)
    finally:kernel.CloseHandle(wintypes.HANDLE(h))
def resume():
    original=subprocess.run
    def supervised(cmd,*args,**kw):
        if Path(cmd[0]).name!="splitdiag.exe" or len(cmd)!=6 or cmd[3]!="soak":
            return original(cmd,*args,**kw)
        kw.pop("timeout",None);kw.pop("capture_output",None)
        started=time.monotonic()
        with subprocess.Popen(cmd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,**kw) as p:
            while True:
                try:
                    out,err=p.communicate(timeout=15)
                    return subprocess.CompletedProcess(cmd,p.returncode,out,err)
                except subprocess.TimeoutExpired:
                    elapsed=time.monotonic()-started
                    files=[]
                    for f in Path(cmd[-1]).rglob("*"):
                        try:
                            if f.is_file():files.append((f.suffix,f.stat().st_size))
                        except FileNotFoundError:pass
                    item=dict(arm=cmd[1],pid=p.pid,elapsed_s=round(elapsed,2),**stats(p.pid),
                              wal_B=sum(v for ext,v in files if ext==".wal"),archive_B=sum(v for ext,v in files if ext==".qvp"))
                    with (HERE/"soak-watch.jsonl").open("a",encoding="utf-8") as f:print(json.dumps(item),file=f)
                    if elapsed>=900:
                        p.kill();p.communicate()
                        raise TimeoutError(item)
    subprocess.run=supervised
    try:run(False)
    finally:subprocess.run=original
if __name__=="__main__":resume()
