"""Independent qv-server process A/B benchmark for bb1e949 vs current tree.

Fixes all measurement issues listed in the brief:
- Planned reads = rate * scheduled duration (never counted on send).
- Write failure outside the intentional kill window is a hard failure.
- CPU time is exact float seconds (both process CPU and Windows system CPU).
- Warmup tags (warm-sep-*) never overlap verified series (live-*).
- Distinguishes HTTP stream connections, sync cohort requests/rounds, confirmed points,
  and sync_wait_ns / sync_round_ns (never treating missing waits as zero).
"""
from pathlib import Path
import ctypes as ct
import json
import os
import pathlib as pl
import secrets
import shutil
import subprocess as sp
import sys
import tempfile
import time

here = Path(__file__).resolve().parent
baseline = Path(sys.argv[1]).resolve()
modes = sys.argv[2].split(",") if len(sys.argv) > 2 else ["writer"]
PAIR_SEQ = [("baseline", None), ("current", None), ("current", None), ("baseline", None)]
cur = Path.cwd()
out_root = here / "runs"
out_root.mkdir(exist_ok=True)


def system_busy_seconds():
    idle, kern, user = ct.c_ulonglong(), ct.c_ulonglong(), ct.c_ulonglong()
    ct.windll.kernel32.GetSystemTimes(ct.byref(idle), ct.byref(kern), ct.byref(user))
    conv = lambda v: v.value / 1e7
    return (conv(kern) + conv(user)), (conv(kern) + conv(user) - conv(idle))


def build_tree(root: Path, work: Path):
    work.mkdir(parents=True, exist_ok=True)
    bins = {}
    for name, sub in [("server", "./cmd/qv-server"), ("ctl", "./cmd/qvctl")]:
        out = work / (name + ".exe")
        sp.run(["go", "build", "-o", str(out), sub], cwd=str(root), check=True)
        bins[name] = out
    local_src = work / "driver_main.go"
    local_src.write_text((here / "driver.go").read_text(encoding="utf-8").replace("//go:build ignore", ""), encoding="utf-8")
    drv = work / "drv.exe"
    sp.run(["go", "build", "-o", str(drv), str(local_src)], cwd=str(root), check=True)
    bins["drv"] = drv
    return bins


def server_cpu(srv_proc):
    kernel = ct.windll.kernel32
    h = ct.c_void_p(int(srv_proc._handle))
    ticks = [ct.c_ulonglong() for _ in range(4)]
    kernel.GetProcessTimes(h, *[ct.byref(t) for t in ticks])
    return (ticks[2].value + ticks[3].value) / 1e7


def proc_mem(p):
    kernel = ct.windll.kernel32
    h = ct.c_void_p(int(p._handle))
    mem = (ct.c_size_t * 11)()
    mem[0] = ct.sizeof(mem)
    ct.windll.psapi.GetProcessMemoryInfo(h, ct.byref(mem), ct.sizeof(mem))
    handles = ct.c_uint32()
    kernel.GetProcessHandleCount(h, ct.byref(handles))
    return {"rss": mem[2], "handles": handles.value}


all_summaries = []
def _run_single(label, bins, mode, duration, read_rate):
    d = pl.Path(tempfile.mkdtemp(prefix=f"run_{label}_{mode}_", dir=str(out_root))).resolve()
    home = d / "server"
    r_init = None
    for attempt in range(6):
        r_init = sp.run([str(bins["server"]), "-dir", str(home), "-init"], capture_output=True, text=True, creationflags=sp.CREATE_NO_WINDOW)
        if r_init.returncode == 0:
            break
        time.sleep(0.8)
    if not r_init or r_init.returncode != 0:
        raise RuntimeError("init failed after retries: " + (r_init.stderr if r_init else ""))
    env = dict(os.environ, QV_PROFILE=str(home / "client.json"))
    pwd = secrets.token_hex(20) + "\n"

    import ssl
    import urllib.request
    prof = None
    ctx_ssl = None

    def adm(*args):
        x = sp.run([str(bins["ctl"]), "-session", str(d / "adm"), "-admin", *args], input=pwd, env=env, capture_output=True, text=True, timeout=30, check=True)
        return {} if x.stdout.strip() == "OK" else json.loads(x.stdout)

    def setup_ssl():
        nonlocal prof, ctx_ssl, opener_with_ssl
        prof = json.loads((home / "client.json").read_text(encoding="utf-8"))
        ctx_ssl = ssl.create_default_context(cadata=prof["Certificate"])
        opener_with_ssl = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx_ssl))

    adm_token = ["", ""]  # token, raw password string without newline
    opener_with_ssl = None

    def admin_http(method, path, body=None, retry=True):
        if path not in ("login", "bootstrap") and not adm_token[0]:
            data = json.dumps({"username": "owner", "password": adm_token[1]}).encode()
            req = urllib.request.Request(f"https://127.0.0.1:{prof['AdminPort']}/admin/v2/login", data=data, method="POST",
                                         headers={"Content-Type": "application/json"})
            with opener_with_ssl.open(req, timeout=15) as r:
                adm_token[0] = json.loads(r.read())["access_token"]
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(f"https://127.0.0.1:{prof['AdminPort']}/admin/v2/{path}", data=data, method=method,
                                     headers={"Authorization": "Bearer " + adm_token[0], "Content-Type": "application/json"} if adm_token[0] else {"Content-Type": "application/json"})
        try:
            with opener_with_ssl.open(req, timeout=15) as r:
                raw = r.read()
                return json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as e:
            if e.code == 401 and retry:
                adm_token[0] = ""
                return admin_http(method, path, body, retry=False)
            raise

    prof = json.loads((home / "client.json").read_text(encoding="utf-8"))
    ctx_ssl = ssl.create_default_context(cadata=prof["Certificate"])
    opener_with_ssl = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx_ssl))

    def launch():
        ef = (d / "server_stderr.log").open("ab", buffering=0)
        p = sp.Popen([str(bins["server"]), "-dir", str(home)], stdout=ef, stderr=ef, creationflags=sp.CREATE_NO_WINDOW)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if p.poll() is not None:
                ef.close()
                raise RuntimeError("server exited early: " + (d / "server_stderr.log").read_text(encoding="utf-8", errors="replace"))
            try:
                r = opener_with_ssl.open(urllib.request.Request(f"https://127.0.0.1:{prof['AdminPort']}/admin/v2/status", headers={"Authorization": "Bearer invalid"}), timeout=1)
                r.read()
                ef.close()
                return p
            except urllib.error.HTTPError as e:
                if e.code in (401, 403):
                    ef.close()
                    return p
            except Exception:
                time.sleep(0.05)
        p.kill()
        p.wait(timeout=10)
        ef.close()
        raise RuntimeError("admin port failed to become ready: " + (d / "server_stderr.log").read_text(encoding="utf-8", errors="replace"))
    s = launch()
    try:
        adm_token[1] = pwd.strip()
        code = (home / "setup.code").read_text(encoding="utf-8").strip()
        admin_http("POST", "bootstrap", {"username": "owner", "setup_code": code, "password": adm_token[1]})
        adm_token[0] = ""
        def rev_post(path, body):
            b = dict(body)
            b["revision"] = admin_http("GET", "status")["revision"]
            return admin_http("POST", path, b)

        admin_http("POST", "users", {"username": "sensor", "kind": "service"})
        rev_post("grants", {"username": "sensor", "db": "plant", "table": "temperature", "action": "both"})
        rev = admin_http("GET", "status")["revision"]
        token_text = None
        if mode == "multi":
            for i in range(4):
                admin_http("POST", "databases", {"db": f"db{i}"})
                rev = admin_http("GET", "status")["revision"]
                for j in range(3):
                    admin_http("POST", "tables", {"db": f"db{i}", "table": f"t{j}", "kind": "float"})
                    rev = admin_http("GET", "status")["revision"]
            pw_person = secrets.token_hex(12) + "Zz9!"
            uname = f"mw{int(time.time()*1000)%1000000}"
            r = admin_http("POST", "users", {"username": uname, "kind": "person"})
            rev = admin_http("GET", "status")["revision"]
            for i in range(4):
                admin_http("POST", "grants", {"username": uname, "db": f"db{i}", "scope": "database", "action": "both", "revision": rev})
                rev = admin_http("GET", "status")["revision"]
            req = urllib.request.Request(f"https://127.0.0.1:{prof['Port']}/api/v2/activate",
                                         data=json.dumps({"username": uname, "activation_code": r["activation_code"], "password": pw_person}).encode(),
                                         method="POST", headers={"Content-Type": "application/json"})
            opener_with_ssl.open(req, timeout=15).read()
            req2 = urllib.request.Request(f"https://127.0.0.1:{prof['Port']}/api/v2/login",
                                          data=json.dumps({"username": uname, "password": pw_person}).encode(),
                                          method="POST", headers={"Content-Type": "application/json"})
            token_text = json.loads(opener_with_ssl.open(req2, timeout=15).read())["access_token"]
            (d / "multi_user.json").write_text(json.dumps({"u": uname, "p": pw_person}), encoding="utf-8")
        else:
            key_raw = rev_post("keys", {"username": "sensor", "name": "k", "db": "plant", "table": "temperature", "action": "both", "days": 2})
            token_text = key_raw["access_token"]

        token_file = d / "sdk.key"
        token_file.write_text(token_text, encoding="utf-8")

        confirmed_path = d / "confirmed.json"
        denv = dict(env, QV_CONFIRMED_OUT=str(confirmed_path))
        out_f = (d / "out.jsonl").open("w", encoding="utf-8")
        err_f = (d / "err.log").open("w", encoding="utf-8")
        args = [str(bins["drv"]), mode, str(token_file), str(duration), str(read_rate)]
        proc = sp.Popen(args, env=denv, stdout=out_f, stderr=err_f)

        t0 = time.monotonic()
        metrics_samples = []
        clean_mode = mode == "multi"
        ok_run = False
        try:
            end_sample_s = 90 if clean_mode else duration
            for t in range(5, end_sample_s + 1, 5):
                time.sleep(max(0, t - (time.monotonic() - t0)))
                if proc.poll() is not None and t < duration - 5 and not (clean_mode and t >= 50):
                    raise RuntimeError(f"driver exited early rc={proc.returncode}: " + (d / "err.log").read_text()[-1200:])
                m = admin_http("GET", "metrics")
                metrics_samples.append({
                    "at": t, "confirmed_points": m.get("confirmed_points"), "sync_rounds": m.get("sync_rounds"),
                    "sync_requests": m.get("sync_requests"), "sync_round_ns": m.get("sync_round_ns"),
                    "sync_wait_ns": m.get("sync_wait_ns"), "write_append_ns": m.get("write_append_ns"),
                    "stream_active": m.get("stream_active"), "stream_inflight": m.get("stream_inflight_batches"),
                    "goroutines": m.get("goroutines"), "heap_bytes": m.get("heap_bytes"),
                    "rss": proc_mem(s)["rss"], "handles": proc_mem(s)["handles"], "s_cpu": server_cpu(s),
                    "rejected_calls": sum(v.get("rejected", 0) for v in m.get("requests", {}).values() if isinstance(v, dict)),
                })
            if clean_mode:
                rc = proc.wait(timeout=35)
            else:
                time.sleep(max(0, t0 + duration - time.monotonic()))
                s.kill()
                s.wait(timeout=15)
                try:
                    rc = proc.wait(timeout=45)
                except sp.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)
                    raise RuntimeError("driver hung after server kill: " + (d / "err.log").read_text()[-800:])
        finally:
            out_f.close()
            err_f.close()
        if clean_mode and s.poll() is None:
            s.terminate()
            try:
                s.wait(timeout=10)
            except Exception:
                s.kill()
                s.wait()
        r0 = time.monotonic()
        s = launch()
        restart_s = time.monotonic() - r0
        if mode == "multi":
            # Password sessions are in-memory only and do not survive restart by design.
            # Re-login with the same person's password to obtain a fresh session token.
            uname_line = (d / "multi_user.json")
            uinfo = json.loads(uname_line.read_text(encoding="utf-8"))
            req_login = urllib.request.Request(f"https://127.0.0.1:{prof['Port']}/api/v2/login",
                                               data=json.dumps({"username": uinfo["u"], "password": uinfo["p"]}).encode(),
                                               method="POST", headers={"Content-Type": "application/json"})
            new_sess = json.loads(opener_with_ssl.open(req_login, timeout=15).read())["access_token"]
            (d / "verify.key").write_text(new_sess, encoding="utf-8")
            verify_key_file = d / "verify.key"
        else:
            verify_key_file = token_file
        vr = sp.run([str(bins["drv"]), "verify", str(verify_key_file), str(confirmed_path)], env=env, capture_output=True, text=True, timeout=600)
        if vr.returncode != 0:
            raise RuntimeError("verify failed: " + vr.stderr[-1200:])
        vj = json.loads(vr.stdout.strip().splitlines()[-1])
        lines = (d / "out.jsonl").read_text(encoding="utf-8").strip().splitlines()
        final = None
        for ln in reversed(lines):
            obj = json.loads(ln)
            if obj.get("type") == "final":
                final = obj
                break
        if final is None:
            raise RuntimeError("missing final: " + (d / "err.log").read_text()[-800:])
        assert vj["verified"] == vj["confirm_sum"] == final["confirmed"], (vj, final)
        if final["fail_writes"] > 0:
            raise RuntimeError(f"write failures: {final['fail_writes']}")

        def delta(key):
            if metrics_samples[0][key] is None or metrics_samples[-1][key] is None:
                return None
            return metrics_samples[-1][key] - metrics_samples[0][key]

        summary = {
            "label": label, "mode": mode, "duration": duration,
            "confirmed": final["confirmed"], "submitted": final["submitted"],
            "clean_close": final.get("clean_close"), "supply_s": final.get("supply_s"), "drain_s": final.get("drain_s"), "idle_obs_s": final.get("idle_obs_s"), "e2e_s": final.get("e2e_s"),
            "pps": final["confirmed"] / (final.get("supply_s") or duration),
            "confirmed_e2e_pps": final.get("confirmed_e2e_pps"),
            "confirmed_supply_pps": final.get("confirmed_supply_pps"),
            "supply_pps": final.get("supply_pps"),
            "confirmed_points_delta": delta("confirmed_points"),
            "sync_rounds_delta": delta("sync_rounds"), "sync_requests_delta": delta("sync_requests"),
            "sync_wait_ns_delta": delta("sync_wait_ns"), "sync_round_ns_delta": delta("sync_round_ns"),
            "append_ns_delta": delta("write_append_ns"),
            "latest_q": final.get("latest_q"), "range_q": final.get("range_q"),
            "q_plan": (final.get("latest_q") or {}).get("planned", 0) + (final.get("range_q") or {}).get("planned", 0),
            "q_ok": (final.get("latest_q") or {}).get("ok", 0) + (final.get("range_q") or {}).get("ok", 0),
            "unknown_writes": final["unknown_writes"], "client_cpu_s": final["client_cpu_s"],
            "client_total_alloc": final.get("client_total_alloc"), "client_num_gc": final.get("client_num_gc"),
            "srv_cpu_s": metrics_samples[-1]["s_cpu"] if not clean_mode else metrics_samples[8]["s_cpu"],
            "s_cpu_samples": [round(m["s_cpu"], 2) for m in metrics_samples],
            "rss_peak_mb": max(m["rss"] for m in metrics_samples) / 1048576,
            "rss_end_mb": metrics_samples[-1]["rss"] / 1048576,
            "handles_end": metrics_samples[-1]["handles"],
            "goroutines_end": metrics_samples[-1]["goroutines"],
            "stream_active_samples": [m["stream_active"] for m in metrics_samples],
            "heap_end_mb": metrics_samples[-1]["heap_bytes"] / 1048576 if metrics_samples[-1]["heap_bytes"] else None,
            "restart_s": restart_s, "verify": vj,
        }
        (here / f"res_{label}_{mode}_{int(time.time()*1000)}.json").write_text(json.dumps({"summary": summary, "samples": metrics_samples, "ticks": [json.loads(l) for l in lines]}, indent=2), encoding="utf-8")
        lq, rq = summary["latest_q"] or {}, summary["range_q"] or {}
        print(f"SUMMARY {label} {mode} conf_pps10k={summary['pps']/1e4:.2f} e2e_pps10k={(summary['confirmed_e2e_pps'] or 0)/1e4:.2f} confirmed={summary['confirmed']} supply_s={summary['supply_s']} drain_s={summary['drain_s']} L_ok={lq.get('ok')}/{lq.get('planned')} Lp99={lq.get('p99_ms')} R_ok={rq.get('ok')}/{rq.get('planned')} Rp99={rq.get('p99_ms')} srvCPU={summary['srv_cpu_s']:.2f}s rssPeak={summary['rss_peak_mb']:.1f}MB rssEnd={summary['rss_end_mb']:.1f}MB gorEnd={summary['goroutines_end']} streamsEnd={summary['stream_active_samples'][-1]} verified={vj['verified']}", flush=True)
        all_summaries.append(summary)
        ok_run = True
    finally:
        if s.poll() is None:
            s.kill()
            s.wait(timeout=10)
        if ok_run:
            shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    # Sequential compile of both trees to avoid CPU contention during runs.
    with tempfile.TemporaryDirectory() as tmp:
        tmpd = pl.Path(tmp)
        b_bins = None
        if os.environ.get("QV_PAIR_ONLY") != "current":
            print("building baseline...", flush=True)
            b_bins = build_tree(baseline, tmpd / "base")
        print("building current...", flush=True)
        c_bins = build_tree(cur, tmpd / "curr")
        seq = [("baseline", b_bins), ("current", c_bins), ("current", c_bins), ("baseline", b_bins)]
        if os.environ.get("QV_PAIR_ONLY") == "current":
            seq = [("current", c_bins)]
        for m in modes:
            for label, bins in seq:
                _run_single(label, bins, m, {"writer": 45, "sync": 30, "multi": 60, "singlec": 45}[m], 50)
        (here / "ab_summary_wip_fix.json").write_text(json.dumps(all_summaries, indent=2), encoding="utf-8")
