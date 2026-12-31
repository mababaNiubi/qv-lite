"""Same-machine ABBA A/B benchmark for retry/reliability fixes.

Baseline MUST be a snapshot directory of the working tree taken BEFORE this round's
edits (including uncommitted changes from previous rounds), NOT git HEAD.
Usage:
    python -B -X utf8 ab.py <baseline_dir> writer,singlec,sync,multi,lowload,qburst,throttle,throttlekill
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
cur = Path.cwd()
out_root = here / "runs"
out_root.mkdir(exist_ok=True)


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
MODE_DUR = {"writer": 45, "sync": 30, "multi": 60, "singlec": 45, "lowload": 12, "qburst": 14, "throttle": 28, "throttlekill": 12}


def _run_single(label, bins, mode, duration, read_rate):
    d = pl.Path(tempfile.mkdtemp(prefix=f"run_{label}_{mode}_", dir=str(out_root))).resolve()
    home = d / "server"
    # For throttle modes, pre-seed server.json with tight per-table write quota
    # BEFORE server init/launch so real 429 QUOTA refusals occur on streams.
    # -init creates home dir first; we run init then write server.json before first launch.
    r_init = None
    for attempt in range(6):
        r_init = sp.run([str(bins["server"]), "-dir", str(home), "-init"], capture_output=True, text=True, creationflags=sp.CREATE_NO_WINDOW)
        if r_init.returncode == 0:
            break
        time.sleep(0.8)
    if not r_init or r_init.returncode != 0:
        raise RuntimeError("init failed: " + (r_init.stderr if r_init else ""))

    if mode in ("throttle", "throttlekill"):
        (home / "server.json").write_text(json.dumps({
            "limits": {"database_idle_seconds": 600, "per_table": {"writes": 4}},
            "shutdown_seconds": 30, "reserve_mib": 256,
        }), encoding="utf-8")

    env = dict(os.environ, QV_PROFILE=str(home / "client.json"))
    pwd = secrets.token_hex(20) + "\n"

    import ssl
    import urllib.request
    prof = json.loads((home / "client.json").read_text(encoding="utf-8"))
    ctx_ssl = ssl.create_default_context(cadata=prof["Certificate"])
    opener_with_ssl = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx_ssl))

    adm_token = ["", ""]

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
        raise RuntimeError("admin port failed to become ready")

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
        token_text = None
        if mode == "multi":
            for i in range(4):
                admin_http("POST", "databases", {"db": f"db{i}"})
                for j in range(3):
                    admin_http("POST", "tables", {"db": f"db{i}", "table": f"t{j}", "kind": "float"})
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
            # Grant plant.temperature and all multi dbs if needed
            f_manage_rev = admin_http("GET", "status")["revision"]
            admin_http("POST", "grants", {"username": "sensor", "db": "plant", "table": "temperature", "action": "both", "revision": f_manage_rev})
            key_raw = rev_post("keys", {"username": "sensor", "name": "k", "db": "plant", "table": "temperature", "action": "both", "days": 2})
            token_text = key_raw["access_token"]

        token_file = d / "sdk.key"
        token_file.write_text(token_text, encoding="utf-8")

        confirmed_path = d / "confirmed.json"
        denv = dict(env, QV_CONFIRMED_OUT=str(confirmed_path))
        out_f = (d / "out.jsonl").open("w", encoding="utf-8")
        err_f = (d / "err.log").open("w", encoding="utf-8")
        args = [str(bins["drv"]), mode, str(token_file), str(duration), str(read_rate)]
        t0 = time.monotonic()
        proc = sp.Popen(args, env=denv, stdout=out_f, stderr=err_f)
        metrics_samples = []
        clean_mode = mode in ("multi", "lowload", "qburst", "throttle")
        ok_run = False
        try:
            if clean_mode:
                end_sample_s = 95 if mode == "multi" else (78 if mode == "throttle" else duration + 8)
                step = 5 if mode != "lowload" else 2
                for t in range(step, end_sample_s + 1, step):
                    time.sleep(max(0, t - (time.monotonic() - t0)))
                    if proc.poll() is not None and not (t >= duration + 1):
                        break
                    if proc.poll() is not None:
                        break
                    try:
                        m = admin_http("GET", "metrics")
                    except Exception:
                        continue
                    metrics_samples.append({
                        "at": t, "confirmed_points": m.get("confirmed_points"), "quota_rejections": m.get("quota_rejections"),
                        "sync_rounds": m.get("sync_rounds"), "sync_requests": m.get("sync_requests"),
                        "stream_active": m.get("stream_active"), "stream_inflight": m.get("stream_inflight_batches"),
                        "stream_inflight_points": m.get("stream_inflight_points"),
                        "goroutines": m.get("goroutines"), "heap_bytes": m.get("heap_bytes"),
                        "rss": proc_mem(s)["rss"], "handles": proc_mem(s)["handles"], "s_cpu": server_cpu(s),
                    })
                    if proc.poll() is not None and t >= duration + 2:
                        break
                rc = proc.wait(timeout=45)
            else:
                # Kill mode: kill server during active window.
                kill_at = 9.0 if mode == "throttlekill" else float(duration)
                while time.monotonic() - t0 < kill_at:
                    now_s = int(time.monotonic() - t0)
                    time.sleep(1.0)
                    if now_s % 5 == 0 and now_s >= 5:
                        try:
                            m = admin_http("GET", "metrics")
                            metrics_samples.append({
                                "at": now_s, "confirmed_points": m.get("confirmed_points"), "quota_rejections": m.get("quota_rejections"),
                                "stream_active": m.get("stream_active"), "stream_inflight": m.get("stream_inflight_batches"),
                                "goroutines": m.get("goroutines"), "heap_bytes": m.get("heap_bytes"),
                                "rss": proc_mem(s)["rss"], "handles": proc_mem(s)["handles"], "s_cpu": server_cpu(s),
                            })
                        except Exception:
                            pass
                s.kill()
                s.wait(timeout=15)
                try:
                    rc = proc.wait(timeout=35)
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
            uinfo = json.loads((d / "multi_user.json").read_text(encoding="utf-8"))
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
            raise RuntimeError("missing final: " + (d / "err.log").read_text(encoding="utf-8")[-800:])
        if vj["verified"] != vj["confirm_sum"] or final["clean_close"] and vj["verified"] != final["confirmed"]:
            raise RuntimeError(f"verified mismatch: vj={vj} final_conf={final['confirmed']}")
        if final.get("fail_writes", 0) > 0:
            raise RuntimeError(f"write failures: {final['fail_writes']}")

        samples = metrics_samples
        summary = {
            "label": label, "mode": mode, "duration": duration,
            "confirmed": final["confirmed"], "submitted": final["submitted"],
            "clean_close": final.get("clean_close"), "supply_s": final.get("supply_s"), "drain_s": final.get("drain_s"),
            "idle_obs_s": final.get("idle_obs_s"), "e2e_s": final.get("e2e_s"),
            "pps": final["confirmed"] / (final.get("supply_s") or duration),
            "confirmed_e2e_pps": final.get("confirmed_e2e_pps"),
            "confirmed_supply_pps": final.get("confirmed_supply_pps"),
            "supply_pps": final.get("supply_pps"),
            "sync_rounds_delta": (samples[-1]["sync_rounds"] - samples[0]["sync_rounds"]) if len(samples) > 1 and "sync_rounds" in samples[0] else None,
            "latest_q": final.get("latest_q"), "range_q": final.get("range_q"),
            "lowload": {k: v for k, v in final.items() if k.startswith("lowload_")},
            "qburst_latest": final.get("qburst_latest"), "qburst_range": final.get("qburst_range"),
            "throttle_samples": final.get("throttle_samples"), "recovery_pps": final.get("recovery_pps"),
            "quota_rejections_delta": (samples[-1]["quota_rejections"] - samples[0]["quota_rejections"]) if len(samples) > 1 and samples[0].get("quota_rejections") is not None else None,
            "unknown_writes": final.get("unknown_writes", 0), "client_cpu_s": final.get("client_cpu_s"),
            "client_total_alloc": final.get("client_total_alloc"), "client_num_gc": final.get("client_num_gc"),
            "srv_cpu_s": samples[-1]["s_cpu"] if samples and not clean_mode else (samples[min(len(samples)-1, 8)]["s_cpu"] if samples else 0),
            "rss_peak_mb": max(m["rss"] for m in samples) / 1048576 if samples else 0,
            "rss_end_mb": samples[-1]["rss"] / 1048576 if samples else 0,
            "handles_end": samples[-1]["handles"] if samples else 0,
            "goroutines_end": samples[-1]["goroutines"] if samples else 0,
            "stream_active_end": samples[-1]["stream_active"] if samples else 0,
            "restart_s": restart_s, "verify": vj,
        }
        (here / f"res_{label}_{mode}_{int(time.time()*1000)}.json").write_text(json.dumps({"summary": summary}, indent=2), encoding="utf-8")
        print(f"SUMMARY {label} {mode} conf_pps10k={summary['pps']/1e4:.2f} confirmed={summary['confirmed']} qrej={summary['quota_rejections_delta']} lowload={summary['lowload']} qburst={mode=='qburst'} verified={vj['verified']} rssPeak={summary['rss_peak_mb']:.1f}MB gorEnd={summary['goroutines_end']}", flush=True)
        all_summaries.append(summary)
        ok_run = True
    finally:
        if s.poll() is None:
            s.kill()
            s.wait(timeout=10)
        if ok_run:
            shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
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
                _run_single(label, bins, m, MODE_DUR[m], 0 if m in ("lowload", "qburst") else 50)
        out_name = os.environ.get("QV_AB_OUT", "ab_summary.json")
        (here / out_name).write_text(json.dumps(all_summaries, indent=2), encoding="utf-8")
