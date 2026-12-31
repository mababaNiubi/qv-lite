"""Independent qv-server process A/B benchmark with real TLS, planned reads,
WAL sync, strong kill, restart and bit-exact confirmation verification.

Usage:
  python -B docs/research/testdata/server_arch_20261231/proc_ab.py <baseline_dir> [mode seconds]
"""
from pathlib import Path
import json
import os
import pathlib as pl
import secrets
import subprocess as sp
import sys
import tempfile
import time

here = Path(__file__).resolve().parent
baseline = Path(sys.argv[1]).resolve()
mode = sys.argv[2] if len(sys.argv) > 2 else "writer"
seconds = int(sys.argv[3]) if len(sys.argv) > 3 else 45
cur = Path.cwd()
out_root = here / "proc_results"
out_root.mkdir(exist_ok=True)


def build_tree(root: Path, work: Path):
    work.mkdir(parents=True, exist_ok=True)
    bins = {}
    for name, sub in [("server", "./cmd/qv-server"), ("ctl", "./cmd/qvctl"), ("drv", "./docs/research/testdata/server_arch_20261231/proc_driver.go")]:
        if sub.endswith(".go"):
            # Copy driver into work to avoid overlapping package paths.
            local_src = work / "driver_main.go"
            src_file = here / "proc_driver.go"
            local_src.write_text(src_file.read_text(encoding="utf-8").replace("//go:build ignore", ""), encoding="utf-8")
            out = work / (name + ".exe")
            sp.run(["go", "build", "-o", str(out), str(local_src)], cwd=str(root), check=True)
        else:
            out = work / (name + ".exe")
            sp.run(["go", "build", "-o", str(out), sub], cwd=str(root), check=True)
        bins[name] = out
    return bins


# Build both trees once up front (sequential to avoid compile CPU contention).
with tempfile.TemporaryDirectory() as tmp:
    tmpd = pl.Path(tmp)
    print("building baseline...", flush=True)
    b_bins = build_tree(baseline, tmpd / "base")
    print("building current...", flush=True)
    c_bins = build_tree(cur, tmpd / "curr")

    def run_one(label: str, bins: dict):
        d = Path(tempfile.mkdtemp(prefix=f"qv_{label}_{mode}_", dir=str(out_root)))
        home = d / "server"
        sp.run([str(bins["server"]), "-dir", str(home), "-init"], check=True, stdout=sp.DEVNULL, creationflags=sp.CREATE_NO_WINDOW)
        env = dict(os.environ, QV_PROFILE=str(home / "client.json"))
        ctl = bins["ctl"]
        pwd = secrets.token_hex(20) + "\n"

        def adm(*args, pwd=None):
            x = sp.run([str(ctl), "-session", str(d / "adm"), "-admin", *args], input=pwd, env=env, capture_output=True, text=True, timeout=30, check=True)
            return {} if x.stdout.strip() == "OK" else json.loads(x.stdout)

        def launch():
            p = sp.Popen([str(bins["server"]), "-dir", str(home)], stderr=sp.PIPE, creationflags=sp.CREATE_NO_WINDOW)
            line = p.stderr.readline()
            if b"8444" not in line:
                p.kill()
                raise RuntimeError("server admin failed to start")
            return p

        s = launch()
        try:
            adm("bootstrap", "owner", str(home / "setup.code"), pwd=pwd)
            # Wait until data port listening.
            for _ in range(50):
                line = s.stderr.readline()
                if b"8443" in line:
                    break
            adm("login", "owner", pwd=pwd)
            adm("user-add", "sensor", "service")
            adm("grant", "sensor", "plant", "temperature", "both")
            keyfile = d / "sdk.key"
            adm("-out", str(keyfile), "key-add", "sensor", "stress", "plant", "temperature", "both", "2")
            key_txt = keyfile.read_text().strip()

            # Warmup 3 seconds outside measurement.
            warm = sp.run([str(bins["drv"]), mode, str(keyfile), "2", "3", "0"], env=env, capture_output=True, text=True, timeout=30)
            assert warm.returncode == 0, warm.stderr

            confirmed_path = d / "confirmed.json"
            denv = dict(env, QV_CONFIRMED_OUT=str(confirmed_path))
            args = [str(bins["drv"]), mode, str(keyfile), "12", str(seconds), "50"]
            out_f = (d / "out.jsonl").open("w", encoding="utf-8")
            err_f = (d / "err.log").open("w", encoding="utf-8")
            proc = sp.Popen(args, env=denv, stdout=out_f, stderr=err_f)
            t0 = time.monotonic()
            samples = []
            try:
                for t in range(5, seconds, 5):
                    time.sleep(max(0, start := t0 + t - time.monotonic()))
                    if proc.poll() is not None:
                        raise RuntimeError("driver exited early: " + (d / "err.log").read_text()[-800:])
                    m = adm("status")
                    samples.append({"at": t, "confirmed_points": m.get("confirmed_points"), "sync_rounds": m.get("sync_rounds"),
                                    "sync_round_ns": m.get("sync_round_ns"), "sync_wait_ns": m.get("sync_wait_ns"),
                                    "write_append_ns": m.get("write_append_ns")})
                time.sleep(max(0, t0 + seconds - time.monotonic()))
                s.kill()
                s.wait()
                rc = proc.wait(timeout=60)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=30)
                out_f.close()
                err_f.close()
            if rc != 0:
                raise RuntimeError(f"driver failed rc={rc}: " + (d / "err.log").read_text()[-1000:])
            lines = (d / "out.jsonl").read_text(encoding="utf-8").strip().splitlines()
            for line in lines:
                print(f"[{label}] {line}", flush=True)
            final = json.loads(lines[-1])
            assert final["type"] == "final"

            # Restart and verify every confirmed point bit-exact.
            r0 = time.monotonic()
            s = launch()
            for _ in range(50):
                line = s.stderr.readline()
                if b"8443" in line:
                    break
            restart_s = time.monotonic() - r0
            vr = sp.run([str(bins["drv"]), "verify", str(keyfile), str(confirmed_path)], env=env, capture_output=True, text=True, timeout=900)
            if vr.returncode != 0:
                raise RuntimeError("verify failed: " + vr.stderr[-1000:])
            summary = {
                "label": label, "mode": mode, "seconds": seconds,
                "confirmed": final["confirmed"], "submitted": final["submitted"],
                "pps": final["confirmed"] / seconds,
                "q_plan": final["q_planned"], "q_ok": final["q_ok"], "q_miss": final["q_miss"], "q_rej": final["q_rej"],
                "restart_s": restart_s, "verify": json.loads(vr.stdout.strip().splitlines()[-1]),
                "server_samples": samples, "client_ticks": [json.loads(l) for l in lines[:-1]],
            }
            assert summary["verify"]["verified"] == summary["verify"]["confirm_sum"] == final["confirmed"], summary["verify"]
            (d / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            (here / f"latest_{label}_{mode}_{int(time.time())}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            print(f"SUMMARY {label} confirmed={final['confirmed']} pps_10k={summary['pps']/1e4:.2f} q_ok={summary['q_ok']}/{summary['q_plan']} verified={summary['verify']['verified']} verify_s={summary['verify']['verify_ms']/1000:.2f} restart_s={restart_s:.3f}", flush=True)
            # Clean large data directory after summary saved to keep disk small.
            import shutil
            shutil.rmtree(d, ignore_errors=True)
        finally:
            if s.poll() is None:
                s.kill()
                s.wait()

    for label, bins in [("baseline", b_bins), ("current", c_bins), ("current", c_bins), ("baseline", b_bins)]:
        run_one(label, bins)
