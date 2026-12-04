"""Read-only connection-budget audit. Exit 1 if the API's protected capacity can be consumed by other roles.
  python scripts/db_budget_check.py postgresql://user:pw@host:port/db [--api-role bf_api] [--api-need 30]
Checks: sum of every non-API login role's limit (unlimited = max usable; superusers excluded, they use the reserved slots) must leave >= api-need slots; the API role's own limit
must be >= api-need; the configured pools (env API_DB_POOL_SIZE etc., processes via --api-procs/--worker-procs) must fit their roles."""
import argparse, asyncio, os, sys
import asyncpg

async def main(a) -> int:
    c = await asyncpg.connect(a.dsn)
    mx = int(await c.fetchval("show max_connections")); sup = int(await c.fetchval("show superuser_reserved_connections"))
    res = int(await c.fetchval("show reserved_connections")); usable = mx - sup - res
    roles = await c.fetch("select rolname, rolconnlimit, rolsuper, (select count(*) from pg_stat_activity where usename=rolname) now_conn "
                          "from pg_roles where rolcanlogin and rolname !~ '^pg_' order by 1")
    await c.close()
    print(f"max_connections={mx} superuser_reserved={sup} reserved_connections={res} -> usable={usable}")
    non_api, ok = 0, True
    for r in roles:
        lim = r["rolconnlimit"]; eff = usable if lim < 0 else min(lim, usable)
        if r["rolname"] != a.api_role and not r["rolsuper"]: non_api += eff  # superusers are not counted: they draw on the reserved slots
        print(f"  {r['rolname']:<14} limit={'UNLIMITED' if lim < 0 else lim:<9} super={r['rolsuper']!s:<5} now={r['now_conn']}")
    print(f"non-API worst case = {non_api}; slots left for API = {usable - non_api} (need {a.api_need})")
    if usable - non_api < a.api_need:
        print("FAIL: other roles can consume the API's protected capacity -> give every non-API role a CONNECTION LIMIT"); ok = False
    api_lim = next((r["rolconnlimit"] for r in roles if r["rolname"] == a.api_role), None)
    if api_lim is None or 0 <= api_lim < a.api_need: print(f"FAIL: {a.api_role} limit {api_lim} < {a.api_need}"); ok = False
    g = lambda k, d: int(os.environ.get(k, d))
    api_pp = g("API_DB_POOL_SIZE", 8) + g("API_DB_MAX_OVERFLOW", 4); wk_pp = g("WORKER_DB_POOL_SIZE", 5) + g("WORKER_DB_MAX_OVERFLOW", 0)
    for name, per, procs, role in (("api", api_pp, a.api_procs, a.api_role), ("worker", wk_pp, a.worker_procs, "bf_worker")):
        lim = next((r["rolconnlimit"] for r in roles if r["rolname"] == role), -1)
        need = per * procs; print(f"{name}: {procs} procs * {per} = {need} vs role limit {lim}")
        if 0 <= lim < need: print(f"FAIL: {name} pools can exceed role limit"); ok = False
    print("OK" if ok else "FAILED"); return 0 if ok else 1

ap = argparse.ArgumentParser(); ap.add_argument("dsn"); ap.add_argument("--api-role", default="bf_api"); ap.add_argument("--api-need", type=int, default=30)
ap.add_argument("--api-procs", type=int, default=2); ap.add_argument("--worker-procs", type=int, default=10)
sys.exit(asyncio.run(main(ap.parse_args())))
