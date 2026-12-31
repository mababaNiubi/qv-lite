"""Windows x64. From the repo root: python -B internal/server/testdata/soak/release.py 300"""
import json
import os
import pathlib
import secrets
import subprocess as sp
import sys
import tempfile
import time
import threading
from win_sample import sample

base = pathlib.Path("_audit/release").resolve()
server, ctl, driver = [base / (n + ".exe") for n in ("qv-server", "qvctl", "driver")]


def build():
    base.mkdir(parents=True, exist_ok=True)
    for target, src in [(server, "./cmd/qv-server"), (ctl, "./cmd/qvctl"), (driver, "./internal/server/testdata/soak")]:
        sp.run(["go", "build", "-o", target, src], check=True)


def emit(**kw):
    print(json.dumps(kw), flush=True)


def exercise(d, seconds):
    home = d / "live"
    pwd = secrets.token_hex(20) + "\n"
    dbs = ["plant", "factory", "station"]

    def offline(*args):
        sp.run([server, "-dir", home, *args], check=True, stdout=sp.DEVNULL, timeout=300)

    def env(db):
        return dict(os.environ, QV_PROFILE=str(home / "client.json"), QV_SOAK_DB=db)

    def admin(*args, password=None):
        p = sp.run([ctl, "-admin", "-session", d/("admin-"+home.name), *args], env=env(""), input=password,
                   text=True, capture_output=True, timeout=35)
        if p.returncode:
            raise RuntimeError((args[0], p.stderr[-300:]))
        return json.loads(p.stdout) if p.stdout.strip().startswith("{") else {}

    def launch(initial=False):
        start = time.monotonic()
        p = sp.Popen([server, "-dir", home], stderr=sp.PIPE, creationflags=sp.CREATE_NO_WINDOW)
        try:
            assert b"18544" in p.stderr.readline()
            if initial:
                admin("bootstrap", "owner", home/"setup.code", password=pwd)
            assert b"18543" in p.stderr.readline()
            # Keep alert logs from blocking the service on a full stderr pipe.
            def drain():
                for _ in p.stderr:
                    pass
            threading.Thread(target=drain, daemon=True).start()
            emit(startup=time.monotonic()-start, instance=home.name)
            return p
        except BaseException:
            p.kill()
            p.wait()
            raise

    def issue(db, key):
        admin("-out", d/(key+db), "key-add", "u"+db, key, db, "temperature", "both", "2")

    def verify(key):
        for db in dbs:
            cmd = [driver, d/(key+db), "verify", d/(db+".json")]
            r = json.loads(sp.check_output(cmd, env=env(db), timeout=900))
            assert r["verified"] == sum(json.loads((d/(db+".json")).read_text()))
            emit(instance=home.name, db=db, **r)

    offline("-init", "-port", "18543", "-admin-port", "18544")
    config = home/"server.json"
    cfg = json.loads(config.read_text())
    cfg.update(store_memtable_mib=128, store_frame_cache_mib=32, max_resident_tables=6,
               limits=dict(database_idle_seconds=6, table_idle_seconds=4,
                           per_user=dict(writes=4), per_database=dict(writes=4), per_table=dict(writes=4)))
    config.write_text(json.dumps(cfg))
    p = launch(True)
    procs = {}
    try:
        admin("login", "owner", password=pwd)
        for db in dbs + ["cold"]:
            if db != "plant":
                admin("db-create", db)
                admin("table-create", db, "temperature", "float")
            if db != "cold":
                admin("user-add", "u"+db, "service")
                admin("grant", "u"+db, db, "temperature", "both")
                issue(db, "original")
        begin = time.monotonic()
        for db in dbs:
            with (d/(db+".log")).open("w") as out:
                procs[db] = sp.Popen([driver, d/("original"+db), "4", str(seconds), "20"], env=env(db), stdout=out)
        for t in range(5, seconds, 5):
            time.sleep(max(0, begin+t-time.monotonic()))
            assert all(x.poll() is None for x in procs.values())
            if t % 300 == 0:
                admin("login", "owner", password=pwd)
            m = admin("metrics")
            for field in ["database_close_errors", "sync_errors", "unknown_batches"]:
                assert m[field] == 0, (field, m[field])
            emit(at=t, **sample(p), resources=m["resources"],
                 server_p99_us={k:m["requests"][k]["p99_us"] for k in ("write","latest","scan")},
                 scan_rejected=m["requests"]["scan"]["rejected"],
                 **{k:m[k] for k in ("heap_bytes", "go_memory_bytes", "goroutines", "closed_databases",
                    "data_connections", "sync_pending", "confirmed_points", "scan_stalls", "quota_rejections")})
            if t % 15 == 0:
                admin("stats", "cold", "temperature")
        time.sleep(max(0, begin+seconds-time.monotonic()))
        p.kill()
        p.wait()
        for db, proc in procs.items():
            assert proc.wait(timeout=45) == 0
            lines = (d/(db+".log")).read_text().splitlines()
            final = json.loads(lines[-2])
            assert final["final"] and final["confirmed"] and final["disconnect"]
            emit(db=db, final=final, latency=json.loads(lines[-1]))
            (d/(db+".json")).write_text(json.dumps(final["offsets"]))
    finally:
        for proc in [p, *procs.values()]:
            proc.kill()
            proc.wait()
    # Preserve the actual crash image including WAL before opening any table.
    offline("-backup", d/"backup")
    sp.run([server, "-dir", d/"backup", "-verify"], check=True, timeout=300)
    p = launch()
    try:
        verify("original")
    finally:
        p.kill()
        p.wait()
    home = d/"restored"
    offline("-restore", d/"backup")
    offline("-recover-admin", "owner", "-out", d/"code")
    p = launch()
    try:
        admin("activate", "owner", d/"code", password=pwd)
        admin("login", "owner", password=pwd)
        for db in dbs:
            admin("enable", "u"+db)
            issue(db, "replacement")
            rejected = sp.run([driver, d/("original"+db), "verify", d/(db+".json")], env=env(db),
                              capture_output=True, timeout=15)
            assert rejected.returncode and b"401" in rejected.stderr, rejected.stderr[:160]
        verify("replacement")
        deadline = time.monotonic()+30
        while True:
            m = admin("metrics")
            res = m["resources"]
            if not res["OpenDatabases"] and not res["ResidentTables"]:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(("idle databases still resident", res))
            time.sleep(1)
        assert not m["jobs"] and not m["quota_usage"] and not m["sync_pending"]
        assert not m["database_close_errors"] and not res["EvictionErrors"]
        emit(idle=res, **sample(p), connections=m["data_connections"], goroutines=m["goroutines"])
    finally:
        p.kill()
        p.wait()


if __name__ == "__main__":
    seconds = int(sys.argv[1])
    if not __debug__ or seconds < 12:
        raise ValueError("require assertions and >=12s")
    build()
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        exercise(pathlib.Path(tmp), seconds)
