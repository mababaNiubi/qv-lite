"""Run a disposable qv-server, interrupt writes and verify the confirmed prefix."""
import ctypes as ct
import json
import os
import pathlib as pl
import secrets
import subprocess as sp
import sys
import tempfile
import time

# Windows. Run from repo root with ports 8443 and 8444 free.
writers, seconds, rate = map(int, sys.argv[1:4])
assert 1 <= writers <= 32 and seconds >= 10 and rate >= 0
base = pl.Path("_audit/soak").resolve()
base.mkdir(parents=True, exist_ok=True)
for exe, path in [("qvctl", "./cmd/qvctl"), ("qv-server", "./cmd/qv-server"), ("driver", "./internal/server/testdata/soak")]:
    build = ["go", "build", "-o", base/(exe+".exe")]
    if exe == "qv-server" and "--profile" in sys.argv[4:]:
        from sync_probe import build_probe
        build_probe(build, path)
    elif exe == "qv-server" and "--immediate" in sys.argv[4:]:
        # A/B only: bypass the queue on saturation without editing production files.
        source = pl.Path("internal/server/http.go").resolve()
        original = source.read_text(encoding="utf8")
        marker = "if slots != s.dataSlots {"
        assert original.count(marker) == 1
        with tempfile.TemporaryDirectory(dir=base) as tmp:
            alt = pl.Path(tmp).resolve() / "http.go"
            alt.write_text(original.replace(marker, "if slots != nil {"), encoding="utf8")
            overlay = alt.with_name("overlay.json")
            overlay.write_text(json.dumps({"Replace": {str(source): str(alt)}}))
            sp.run(build + ["-overlay", overlay, path], check=True)
    else:
        sp.run(build + [path], check=True)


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


if not __debug__:
    raise RuntimeError("run without -O to enable postconditions")
with tempfile.TemporaryDirectory(dir="_audit") as td:
    d = pl.Path(td).resolve()
    home = d/"server"
    srv = [base/"qv-server.exe", "-dir", home]
    sp.run(srv+["-init"], check=True, stdout=sp.DEVNULL)
    env = dict(os.environ, QV_PROFILE=str(home/"client.json"))

    def adm(*args, pwd=None):
        cmd = [base/"qvctl.exe", "-session", d/"adm", "-admin", *args]
        x = sp.run(cmd, input=pwd, env=env, capture_output=True, text=True, timeout=30, check=True)
        return {} if x.stdout.strip()=="OK" else json.loads(x.stdout)

    def launch():
        p = sp.Popen(srv, stderr=sp.PIPE, creationflags=sp.CREATE_NO_WINDOW)
        if b"8444" not in p.stderr.readline():
            p.kill()
            p.wait()
            raise RuntimeError("server start failed")
        return p

    pwd = secrets.token_hex(20)+"\n"
    s = launch()
    try:
        adm("bootstrap", "owner", home/"setup.code", pwd=pwd)
        assert b"8443" in s.stderr.readline()
        adm("login", "owner", pwd=pwd)
        adm("user-add", "sensor", "service")
        adm("grant", "sensor", "plant", "temperature", "both")
        adm("-out", d/"sdk", "key-add", "sensor", "stress", "plant", "temperature", "both", "2")
        args = [base/"driver.exe", d/"sdk"]
        with (d/"out").open("w") as out:
            proc = sp.Popen(args+[str(writers), str(seconds), str(rate)], env=env, stdout=out)
            start = time.monotonic()
            try:
                for t in range(5, seconds, 5):
                    time.sleep(max(0, start+t-time.monotonic()))
                    if proc.poll() is not None:
                        raise RuntimeError((d/"out").read_text()[-600:])
                    if t % 480 == 0:
                        adm("login", "owner", pwd=pwd)
                    stat = adm("status")
                    m = sample(s)
                    row = dict(
                        at = t, **m,
                        mem = stat["resources"]["MemtableBytes"],
                        cache = stat["resources"]["CachedFrameBytes"],
                        requests = stat["sync_requests"], rounds=stat["sync_rounds"],
                        wait = stat["sync_wait_ns"], sync=stat["sync_round_ns"],
                        append = stat["write_append_ns"], publish = stat.get("sync_publish_ns",0),
                    )
                    if "pair" in stat:
                        row["pair"] = stat["pair"]
                    if "stages" in stat:
                        row["stages"] = stat["stages"]
                    print(json.dumps(row), flush=True)
                time.sleep(max(0, start+seconds-time.monotonic()))
                s.kill()
                s.wait()
                assert proc.wait(timeout=45)==0
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        lines = (d/"out").read_text().splitlines()
        for line in lines:
            print(line, flush=True)
        final = json.loads(lines[-2])
        assert final["final"] and final["disconnect"]>0
        (d/"confirmed").write_text(json.dumps(final["offsets"]))
        restart = time.monotonic()
        s = launch()
        assert b"8443" in s.stderr.readline()
        print(json.dumps(dict(restart=time.monotonic()-restart)), flush=True)
        result = sp.check_output(args+["verify", d/"confirmed"], env=env, timeout=900)
        assert json.loads(result)["verified"]==final["confirmed"]
        print(result.decode().strip())
    finally:
        s.kill()
        s.wait()
