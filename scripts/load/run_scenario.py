"""One load scenario: fresh DB copy from template -> API (uvicorn) -> N simulated workers + concurrent API readers, with a monitor
that STOPS the run when it becomes unsafe.
  python run_scenario.py --label x --workers 4 --seconds 45 [--api-env K=V ...] [--worker-env K=V ...]
Cluster comes from env: LOAD_PG_HOST (127.0.0.1) LOAD_PG_PORT (5434) LOAD_PG_PW (superuser password, required) and the roles
bf_api / bf_worker / bf_migrate (LOAD_API_PW, LOAD_WORKER_PW, LOAD_MIGRATE_PW). REFUSES to run on port 5432 (the normal server).
Stop conditions (env override): health check fails 3x in a row, connections >= LOAD_STOP_CONN_UTIL (0.90) of usable, API pool wait p99
over LOAD_STOP_POOL_MS (5000) in a 10 s window, RAM >= LOAD_STOP_MEM (92 %), CPU >= LOAD_STOP_CPU (99.5 %) for 30 s, PG unresponsive.
Result JSON -> scripts/load/results/<label>_w<N>.json"""
import argparse, json, os, statistics, subprocess, sys, threading, time, urllib.request
import psutil, psycopg

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.join(HERE, "..", "..")
PY = sys.executable
H, PORT, PW = os.environ.get("LOAD_PG_HOST", "127.0.0.1"), os.environ.get("LOAD_PG_PORT", "5434"), os.environ["LOAD_PG_PW"]
assert PORT != "5432", "refusing to load-test the normal PostgreSQL server (port 5432)"
env_pw = lambda k, d: os.environ.get(k, d)
DB = "bf_load_run"
def dsn(db="postgres", user="postgres", pw=PW): return f"host={H} port={PORT} dbname={db} user={user} password={pw} application_name=bf_loadtest_monitor"
def url(user, pw, db=DB): return f"postgresql+asyncpg://{user}:{pw}@{H}:{PORT}/{db}"
def admin(sql):
    with psycopg.connect(dsn(), autocommit=True) as c: return c.execute(sql).fetchall() if sql.lstrip().lower().startswith("select") else c.execute(sql)

ap = argparse.ArgumentParser()
ap.add_argument("--label", required=True); ap.add_argument("--workers", type=int, default=0)
ap.add_argument("--seconds", type=int, default=45); ap.add_argument("--conc", type=int, default=16)
ap.add_argument("--api-env", nargs="*", default=[]); ap.add_argument("--worker-env", nargs="*", default=[])
ap.add_argument("--api-procs", type=int, default=1)
a = ap.parse_args()
for p_ in psutil.process_iter(["cmdline"]):
    cl = " ".join(p_.info["cmdline"] or [])
    if "uvicorn" in cl and "8100" in cl:
        try: p_.kill()
        except psutil.Error: pass
admin(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{DB}'"); admin(f"DROP DATABASE IF EXISTS {DB}")
admin(f"CREATE DATABASE {DB} TEMPLATE bf_load_tpl OWNER bf_migrate")
api_url, wk_url = url("bf_api", env_pw("LOAD_API_PW", "testapi5434")), url("bf_worker", env_pw("LOAD_WORKER_PW", "testwrk5434"))
base = {**os.environ, "BF_DATABASE_URL": url("bf_migrate", env_pw("LOAD_MIGRATE_PW", "testmig5434")), "API_DATABASE_URL": api_url,
        "WORKER_DATABASE_URL": wk_url, "PYTHONPATH": ROOT, "PYTHONIOENCODING": "utf-8", "PGDB": DB, "LOAD_PG_PORT": PORT, "LOAD_PG_PW": PW}
api_env = {**base, **dict(kv.split("=", 1) for kv in a.api_env)}; w_env = {**base, **dict(kv.split("=", 1) for kv in a.worker_env)}
api_cmd = [PY, "-m", "uvicorn", "app.main:app", "--port", "8100", "--log-level", "warning"] + (["--workers", str(a.api_procs)] if a.api_procs > 1 else [])
api = subprocess.Popen(api_cmd, cwd=ROOT, env=api_env, stdout=subprocess.DEVNULL, stderr=open(os.path.join(HERE, "api_err.log"), "w"))
for _ in range(60):
    try: urllib.request.urlopen("http://127.0.0.1:8100/businesses?page_size=1", timeout=2); break
    except Exception: time.sleep(1)
subprocess.run([PY, "api_load.py", "--seconds", "5", "--conc", "4"], cwd=HERE, env=base, capture_output=True)  # warm-up

# ---- monitor thread: samples cluster + host every 2 s, applies stop conditions ----
mon = {"samples": [], "stopped": None, "procs": []}; halt = threading.Event()
STOP_UTIL, STOP_MEM, STOP_CPU = float(os.environ.get("LOAD_STOP_CONN_UTIL", .90)), float(os.environ.get("LOAD_STOP_MEM", 92)), float(os.environ.get("LOAD_STOP_CPU", 99.5))
def kill_all(why):
    mon["stopped"] = why; print("STOP:", why, flush=True)
    for pr in mon["procs"]:
        try:
            for c in pr.children(recursive=True): c.kill()
            pr.kill()
        except psutil.Error: pass
def monitor():
    hot, health_fail, prev, t_prev = 0, 0, None, time.time()
    try: c = psycopg.connect(dsn(), autocommit=True)
    except Exception as e: kill_all(f"monitor cannot connect: {e}"); return
    usable = int(c.execute("select current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int").fetchone()[0])
    while not halt.is_set():
        t0 = time.time()
        try:
            roles = dict(c.execute("select usename, count(*) from pg_stat_activity where backend_type='client backend' group by 1").fetchall())
            st = c.execute("""select count(*) filter (where state='active'), count(*) filter (where state='idle in transaction'),
                count(*) filter (where wait_event_type='Lock'), coalesce(max(extract(epoch from now()-xact_start)),0)
                from pg_stat_activity where backend_type='client backend' and datname=%s""", (DB,)).fetchone()
            cnt = c.execute("""select relname, n_tup_ins from pg_stat_user_tables where relname in ('backlink_records','crawl_attempts','discovered_pages',
                'backlink_verifications') """).fetchall()
        except Exception as e:
            kill_all(f"PostgreSQL unresponsive: {e}"); return
        try: urllib.request.urlopen("http://127.0.0.1:8100/businesses?page_size=1", timeout=5); health_fail = 0
        except Exception: health_fail += 1
        cpu, mem = psutil.cpu_percent(), psutil.virtual_memory().percent
        total = sum(roles.values()); ins = {k: v for k, v in cnt}
        smp = {"t": round(t0, 1), "conn_total": total, "by_role": roles, "active": st[0], "idle_in_tx": st[1], "lock_waiters": st[2],
               "longest_xact_s": round(float(st[3]), 1), "cpu": cpu, "mem": mem, "inserted": ins,
               "rss_mb": round(sum(p.memory_info().rss for pr in mon["procs"] for p in [pr] + pr.children(recursive=True) if p.is_running()) / 1e6)}
        mon["samples"].append(smp)
        hot = hot + 1 if cpu >= STOP_CPU else 0
        if health_fail >= 3: kill_all("API health check failed 3x"); return
        if total / usable >= STOP_UTIL: kill_all(f"connections {total}/{usable} >= {STOP_UTIL:.0%}"); return
        if mem >= STOP_MEM: kill_all(f"RAM {mem}% >= {STOP_MEM}%"); return
        if hot * 2 >= 30: kill_all(f"CPU >= {STOP_CPU}% for 30 s"); return
        halt.wait(max(0.1, 2 - (time.time() - t0)))
    c.close()
mon["procs"].append(psutil.Process(api.pid))
mt = threading.Thread(target=monitor, daemon=True); mt.start()

wp = subprocess.Popen([PY, "worker_sim.py", "--workers", str(a.workers), "--seconds", str(a.seconds + 5)], cwd=HERE, env=w_env,
                      stdout=subprocess.PIPE, text=True) if a.workers else None
if wp: mon["procs"].append(psutil.Process(wp.pid))
time.sleep(5 if a.workers else 0)  # workers ramp up first
t_load = time.time()
load = subprocess.run([PY, "api_load.py", "--seconds", str(a.seconds), "--conc", str(a.conc)], cwd=HERE, env=base, capture_output=True, text=True)
res = json.loads(load.stdout.strip().splitlines()[-1]) if load.stdout.strip() else {"error": load.stderr[-500:]}
if wp:
    out, _ = wp.communicate(); res["workers_result"] = json.loads(out.strip().splitlines()[-1]) if out.strip() else None
halt.set(); mt.join(5)
S = [s for s in mon["samples"] if s["t"] >= t_load - 1]
if S:
    res["pg"] = {"conn_total_max": max(s["conn_total"] for s in S), "conn_total_avg": round(statistics.mean(s["conn_total"] for s in S), 1),
                 "api_conn_max": max(s["by_role"].get("bf_api", 0) for s in S), "worker_conn_max": max(s["by_role"].get("bf_worker", 0) for s in S),
                 "active_max": max(s["active"] for s in S), "idle_in_tx_max": max(s["idle_in_tx"] for s in S),
                 "lock_waiters_max": max(s["lock_waiters"] for s in S), "longest_xact_s_max": max(s["longest_xact_s"] for s in S)}
    dt = max(S[-1]["t"] - S[0]["t"], 1)
    res["insert_rows_per_s"] = {k: round((S[-1]["inserted"].get(k, 0) - S[0]["inserted"].get(k, 0)) / dt, 1) for k in S[-1]["inserted"]}
    res["cpu_max"] = max(s["cpu"] for s in S); res["mem_max"] = max(s["mem"] for s in S); res["app_rss_mb_max"] = max(s["rss_mb"] for s in S)
res.update(label=a.label, workers=a.workers, stopped=mon["stopped"], api_procs=a.api_procs)
for c_ in psutil.Process(api.pid).children(recursive=True) + [psutil.Process(api.pid)]:
    try: c_.kill()
    except psutil.Error: pass
os.makedirs(os.path.join(HERE, "results"), exist_ok=True)
open(os.path.join(HERE, "results", f"{a.label}_w{a.workers}.json"), "w").write(json.dumps(res, indent=1))
print(json.dumps({k: res[k] for k in res if k not in ("per_endpoint", "pg_active_total_samples")}))
