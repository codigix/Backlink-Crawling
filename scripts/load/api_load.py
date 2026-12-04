"""API load generator + system sampler.  python api_load.py --base http://127.0.0.1:8100 --seconds 60 --conc 16
Hits representative read endpoints concurrently; reports p50/p95/p99 per endpoint and overall, errors, timeouts,
the API's own pool-acquire time (Server-Timing: pool;dur=), PG active connections and host CPU/mem samples."""
import argparse, asyncio, json, random, statistics, time
import httpx, psutil, subprocess, os

def pct(v, p):
    if not v: return None
    v = sorted(v); return round(v[min(len(v) - 1, int(len(v) * p / 100))], 1)

async def main(a):
    doms = [f"tgt{i}.test" for i in range(1, 13)]
    def ep():
        d = random.choice(doms)
        return random.choice([
            ("backlinks", f"/backlinks/{d}?page={random.randint(1, 40)}&page_size=50"),
            ("referring_domains", f"/backlinks/{d}/referring-domains?page={random.randint(1, 20)}&page_size=50"),
            ("businesses", "/businesses?page_size=20"),
            ("status", f"/businesses/{d}/status"),
            ("urls", f"/businesses/{d}/urls?page_size=50"),
        ])
    lat, pool, errs, timeouts, samples = {}, [], 0, 0, []
    stop = time.time() + a.seconds
    async def sampler():
        pg = os.environ.get("PGDB", "bf_load")
        while time.time() < stop:
            try:
                n = subprocess.run(["psql", "-U", "postgres", "-h", os.environ.get("LOAD_PG_HOST", "localhost"), "-p", os.environ.get("LOAD_PG_PORT", "5432"), "-d", "postgres", "-tAc",
                    f"select count(*) filter (where state='active'), count(*) from pg_stat_activity where datname='{pg}'"],
                    capture_output=True, text=True, env={**os.environ, "PGPASSWORD": os.environ.get("LOAD_PG_PW", "postgres")}).stdout.strip()
            except Exception: n = "?|?"
            samples.append({"cpu": psutil.cpu_percent(), "mem": psutil.virtual_memory().percent, "pg_active_total": n})
            await asyncio.sleep(2)
    async def client_loop(c):
        nonlocal errs, timeouts
        while time.time() < stop:
            name, path = ep()
            t = time.perf_counter()
            try:
                r = await c.get(a.base + path, timeout=a.timeout)
                ms = (time.perf_counter() - t) * 1000
                if r.status_code >= 500 or r.status_code == 429: errs += 1
                lat.setdefault(name, []).append(ms)
                st = r.headers.get("server-timing", "")
                for part in st.split(","):
                    if part.strip().startswith("pool"):
                        pool.append(float(part.split("dur=")[1]))
            except httpx.TimeoutException: timeouts += 1
            except Exception: errs += 1
            await asyncio.sleep(a.think)
    limits = httpx.Limits(max_connections=a.conc + 4)
    async with httpx.AsyncClient(limits=limits) as c:
        await asyncio.gather(sampler(), *(client_loop(c) for _ in range(a.conc)))
    allv = [x for v in lat.values() for x in v]
    out = {"requests": len(allv), "rps": round(len(allv) / a.seconds, 1), "errors": errs, "timeouts": timeouts,
           "p50": pct(allv, 50), "p95": pct(allv, 95), "p99": pct(allv, 99), "max": round(max(allv), 1) if allv else None,
           "pool_wait_p50": pct(pool, 50), "pool_wait_p99": pct(pool, 99),
           "cpu_avg": round(statistics.mean(s["cpu"] for s in samples), 1) if samples else None,
           "mem_avg": round(statistics.mean(s["mem"] for s in samples), 1) if samples else None,
           "pg_active_total_samples": [s["pg_active_total"] for s in samples][::5],
           "per_endpoint": {k: {"n": len(v), "p50": pct(v, 50), "p95": pct(v, 95), "p99": pct(v, 99)} for k, v in lat.items()}}
    print(json.dumps(out))

ap = argparse.ArgumentParser()
ap.add_argument("--base", default="http://127.0.0.1:8100"); ap.add_argument("--seconds", type=int, default=60)
ap.add_argument("--conc", type=int, default=16); ap.add_argument("--timeout", type=float, default=20)
ap.add_argument("--think", type=float, default=0.02)
asyncio.run(main(ap.parse_args()))
