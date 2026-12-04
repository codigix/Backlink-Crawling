"""One load scenario: fresh DB copy from template -> API (uvicorn) -> N simulated workers + concurrent API readers.
  python run_scenario.py --label before --workers 4 --seconds 45 [--api-env KEY=VAL ...] [--worker-env KEY=VAL ...]
Result JSON is printed and written to scripts/load/results/<label>_w<N>.json."""
import argparse, json, os, subprocess, sys, time, urllib.request
import psutil

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.join(HERE, "..", "..")
PY = sys.executable; PGENV = {**os.environ, "PGPASSWORD": "postgres"}
def psql(sql, db="postgres"):
    return subprocess.run(["psql", "-U", "postgres", "-h", "localhost", "-d", db, "-tAc", sql], capture_output=True, text=True, env=PGENV)

ap = argparse.ArgumentParser()
ap.add_argument("--label", required=True); ap.add_argument("--workers", type=int, default=0)
ap.add_argument("--seconds", type=int, default=45); ap.add_argument("--conc", type=int, default=16)
ap.add_argument("--api-env", nargs="*", default=[]); ap.add_argument("--worker-env", nargs="*", default=[])
ap.add_argument("--api-url", default=None, help="BF_DATABASE_URL for the API (default scratch DB)")
a = ap.parse_args()
DB = "bf_load_run"; URL = f"postgresql+asyncpg://postgres:postgres@localhost:5432/{DB}"
for p_ in psutil.process_iter(["cmdline"]):
    if p_.info["cmdline"] and "python" in p_.info["cmdline"][0].lower() and "uvicorn" in " ".join(p_.info["cmdline"]) and "8100" in " ".join(p_.info["cmdline"]):
        try: p_.kill()
        except psutil.Error: pass
psql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{DB}'")
psql(f"DROP DATABASE IF EXISTS {DB}"); r = psql(f"CREATE DATABASE {DB} TEMPLATE bf_load_tpl"); assert not r.stderr, r.stderr
base = {**os.environ, "BF_DATABASE_URL": URL, "PYTHONPATH": ROOT, "PYTHONIOENCODING": "utf-8"}
api_env = {**base, **dict(kv.split("=", 1) for kv in a.api_env)}
if a.api_url: api_env["BF_DATABASE_URL"] = a.api_url
w_env = {**base, **dict(kv.split("=", 1) for kv in a.worker_env)}
api = subprocess.Popen([PY, "-m", "uvicorn", "app.main:app", "--port", "8100", "--log-level", "warning"], cwd=ROOT, env=api_env,
                       stdout=subprocess.DEVNULL, stderr=open(os.path.join(HERE, "api_err.log"), "w"))
for _ in range(60):
    try: urllib.request.urlopen("http://127.0.0.1:8100/businesses?page_size=1", timeout=2); break
    except Exception: time.sleep(1)
subprocess.run([PY, "api_load.py", "--seconds", "5", "--conc", "4"], cwd=HERE, env={**base, "PGDB": DB}, capture_output=True)  # warm-up
wp = subprocess.Popen([PY, "worker_sim.py", "--workers", str(a.workers), "--seconds", str(a.seconds + 5)], cwd=HERE, env=w_env,
                      stdout=subprocess.PIPE, text=True) if a.workers else None
time.sleep(5 if a.workers else 0)  # workers ramp up first
ap_ = psutil.Process(api.pid)
load = subprocess.run([PY, "api_load.py", "--seconds", str(a.seconds), "--conc", str(a.conc)], cwd=HERE, env={**base, "PGDB": DB},
                      capture_output=True, text=True)
api_rss = round(sum(p.memory_info().rss for p in [ap_] + ap_.children(recursive=True)) / 1e6)
res = json.loads(load.stdout.strip().splitlines()[-1]) if load.stdout.strip() else {"error": load.stderr[-500:]}
res["api_rss_mb"] = api_rss
if wp:
    out, _ = wp.communicate(); res["workers_result"] = json.loads(out.strip().splitlines()[-1]) if out.strip() else None
res.update(label=a.label, workers=a.workers)
for c in psutil.Process(api.pid).children(recursive=True) + [psutil.Process(api.pid)]:
    try: c.kill()
    except psutil.Error: pass
os.makedirs(os.path.join(HERE, "results"), exist_ok=True)
open(os.path.join(HERE, "results", f"{a.label}_w{a.workers}.json"), "w").write(json.dumps(res, indent=1))
print(json.dumps({k: res[k] for k in res if k not in ("per_endpoint", "pg_active_total_samples")}))
print(json.dumps(res.get("per_endpoint"))); print("pg samples (active|total):", res.get("pg_active_total_samples"))
