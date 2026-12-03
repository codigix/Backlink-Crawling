"""Competitor-endpoint benchmark on a scratch DB (default backlink_finder_bench on localhost; refuses anything else).

  python -m scripts.bench_competitors seed   [--competitors 20 --rows 50000]
  python -m scripts.bench_competitors run    [--n 100 --conc 20]
  python -m scripts.bench_competitors explain

Measures through the real FastAPI app (ASGI, real pooled engine), so serialization and pool wait are included."""
import argparse
import asyncio
import os
import statistics
import time

import httpx
from sqlalchemy import event, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import Settings
from app.main import create_app
from app.models import Base
from app.services import competitor_sync

URL = os.environ.get("BF_BENCH_DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/backlink_finder_bench")
_u = make_url(URL)
assert _u.host in ("localhost", "127.0.0.1") and "bench" in _u.database, URL


async def seed(competitors: int, rows: int) -> None:
    eng = create_async_engine(URL)
    async with eng.begin() as c:
        await c.execute(text("DROP SCHEMA public CASCADE"))
        await c.execute(text("CREATE SCHEMA public"))
        await c.run_sync(Base.metadata.create_all)
    t0 = time.time()
    async with eng.begin() as c:
        for name in ("bench.com", "other.com"):
            await c.execute(text("INSERT INTO businesses (domain, original_url, normalized_domain) VALUES (CAST(:d AS varchar), 'https://' || CAST(:d AS varchar), CAST(:d AS varchar))"), {"d": name})
        await c.execute(text("""INSERT INTO competitor_domains (normalized_domain, sync_status, initial_sync_completed_at, last_successful_sync_at,
              next_refresh_at, next_attempt_at, provider_total)
            SELECT 'comp'||g||'.com', 'completed', now(), now(), now() + interval '18 days', now() + interval '18 days', CAST(:r AS int) FROM generate_series(1, CAST(:n AS int)) g"""),
                        {"n": competitors, "r": rows})
        # business 1 tracks competitors 1..5, business 2 tracks 3..8 (3..5 are shared)
        await c.execute(text("""INSERT INTO business_competitors (business_id, competitor_domain_id)
            SELECT 1, id FROM competitor_domains WHERE id <= 5 UNION ALL SELECT 2, id FROM competitor_domains WHERE id BETWEEN 3 AND 8"""))
    for cid in range(1, competitors + 1):  # one competitor per transaction
        async with eng.begin() as c:
            await c.execute(text("""
                INSERT INTO competitor_backlinks (competitor_domain_id, fingerprint, source_url, destination_url, source_domain, destination_domain,
                    anchor_text, rel_attributes, link_type, is_nofollow, is_sponsored, is_ugc, link_class, domain_rating, metrics, raw,
                    last_seen, first_ingested_at, last_observed_at)
                SELECT CAST(:c AS int), md5(CAST(:c AS text) || '-' || g), 'https://d' || dom || '.example/post-' || g, 'https://comp' || CAST(:c AS text) || '.com/page' || (g % 500),
                       'd' || dom || '.example', 'comp' || CAST(:c AS text) || '.com', 'anchor text ' || (g % 97), NULL, 'a',
                       cls IN ('nofollow'), cls = 'sponsored', cls = 'ugc', cls, (dom % 90), jsonb_build_object('donor_indeg', g % 40),
                       jsonb_build_object('src_domain', 'd' || dom || '.example', 'src_url', 'https://d' || dom || '.example/post-' || g, 'anchor',
                                          'anchor text ' || (g % 97), 'title', 'a page title for row ' || g, 'rel', '', 'nofollow', 0,
                                          'link_type', 'a', 'seen_date', '2026-10-15', 'donor_indeg', g % 40, 'dst_url', 'https://comp' || CAST(:c AS text) || '.com/', 'dr', dom % 90),
                       now() - (g % 700) * interval '1 day', now(), now()
                FROM (SELECT g, (power(random(), 3) * 400000)::int AS dom,
                             (ARRAY['follow','follow','follow','follow','follow','nofollow','nofollow','sponsored','ugc','unknown'])[1 + (random() * 9)::int] AS cls
                      FROM generate_series(1, CAST(:r AS int)) g) t"""), {"c": cid, "r": rows})
    # the business's own backlinks: 30k links from sources that overlap the competitor pool
    async with eng.begin() as c:
        await c.execute(text("""INSERT INTO backlink_records (business_id, source_url, destination_url, source_domain, destination_domain,
                first_seen, last_seen, fingerprint, status)
            SELECT 1, 'https://d' || dom || '.example/own-' || g, 'https://bench.com/', 'd' || dom || '.example', 'bench.com', now(), now(), md5('own' || g), 'active'
            FROM (SELECT g, (power(random(), 3) * 400000)::int AS dom FROM generate_series(1, 30000) g) t"""))
    async with eng.begin() as c:
        await c.execute(text("""INSERT INTO competitor_referring_domains
            SELECT competitor_domain_id, source_domain, count(*), count(*) FILTER (WHERE link_class = 'follow'), count(*) FILTER (WHERE is_nofollow),
                   count(*) FILTER (WHERE is_sponsored), count(*) FILTER (WHERE is_ugc), count(*) FILTER (WHERE link_class = 'unknown'),
                   count(DISTINCT destination_url), count(DISTINCT source_url), count(DISTINCT link_type), min(first_seen), max(last_seen),
                   min(first_ingested_at), max(published_at), max(domain_rating) FROM competitor_backlinks GROUP BY 1, 2"""))
        for cid in range(1, competitors + 1):
            await competitor_sync.refresh_stats(c, cid)
    ac = create_async_engine(URL, isolation_level="AUTOCOMMIT")
    async with ac.connect() as c:
        await c.execute(text("VACUUM ANALYZE"))
        n = (await c.execute(text("SELECT count(*) FROM competitor_backlinks"))).scalar_one()
    await ac.dispose()
    print(f"seeded {n:,} competitor backlinks in {time.time() - t0:.0f}s")
    await eng.dispose()


ENDPOINTS = {
    "GET competitors": "/businesses/bench.com/competitors",
    "GET backlink-gap (all)": "/businesses/bench.com/backlink-gap",
    "GET gap competitor=comp3": "/businesses/bench.com/backlink-gap?competitor=comp3.com",
    "GET gap limit=2000 off=2000": "/businesses/bench.com/backlink-gap?limit=2000&offset=2000",
    "GET gap off=10000": "/businesses/bench.com/backlink-gap?offset=10000",
    "GET competitor backlinks": "/competitors/comp3.com/backlinks",
    "GET backlinks (page 1500)": "/competitors/comp3.com/backlinks?page=1500&page_size=25",
    "GET referring-domains": "/competitors/comp3.com/referring-domains",
}


def pct(v, p):
    return sorted(v)[min(len(v) - 1, int(len(v) * p))]


async def run(n: int, conc: int) -> None:
    settings = Settings(_env_file=None, BF_DATABASE_URL=URL)
    from app.core.database import make_engine, make_session_factory
    eng = make_engine(settings)
    app = create_app(settings, [], make_session_factory(eng))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        print(f"pool_size={settings.db_pool_size} max_overflow={settings.db_max_overflow} rows/competitor-page-size=25")
        print(f"{'endpoint':<28}{'mode':<12}{'avg':>8}{'p50':>8}{'p95':>8}{'p99':>8}{'KB':>7}")
        for name, url in ENDPOINTS.items():
            r = await c.get(url)
            assert r.status_code == 200, (url, r.status_code, r.text[:200])
            for mode, workers in (("sequential", 1), (f"x{conc} conc", conc)):
                lat: list[float] = []

                async def worker(k):
                    for _ in range(k):
                        t = time.perf_counter()
                        resp = await c.get(url)
                        lat.append((time.perf_counter() - t) * 1000)
                        assert resp.status_code == 200

                await asyncio.gather(*[worker(n // workers) for _ in range(workers)])
                print(f"{name:<28}{mode:<12}{statistics.mean(lat):8.1f}{pct(lat, .5):8.1f}{pct(lat, .95):8.1f}{pct(lat, .99):8.1f}{len(r.content) / 1024:7.1f}")
    print("pool:", eng.pool.status())
    await eng.dispose()


async def explain() -> None:
    """Capture each endpoint's SQL once and EXPLAIN (ANALYZE, BUFFERS) it with the real parameters."""
    settings = Settings(_env_file=None, BF_DATABASE_URL=URL)
    eng = create_async_engine(URL)
    captured: list[tuple[str, tuple]] = []

    @event.listens_for(eng.sync_engine, "before_cursor_execute")
    def _cap(conn, cursor, statement, parameters, context, executemany):
        captured.append((statement, parameters))

    app = create_app(settings, [], async_sessionmaker(eng, expire_on_commit=False))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        for name, url in ENDPOINTS.items():
            captured.clear()
            await c.get(url)
            print("=" * 100, f"\n{name}  {url}")
            async with eng.connect() as conn:
                for stmt, params in list(captured):
                    if not stmt.lstrip().upper().startswith(("SELECT", "WITH")) or "count(*) FROM business_competitors" in stmt:
                        continue
                    res = await conn.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS) " + stmt, params)
                    lines = [r[0] for r in res]
                    print("-" * 60, "\n", stmt.strip().split("\n")[0][:110])
                    print("\n".join(lines[:40]))
    await eng.dispose()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["seed", "run", "explain"])
    ap.add_argument("--competitors", type=int, default=20)
    ap.add_argument("--rows", type=int, default=50000)
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--conc", type=int, default=20)
    a = ap.parse_args()
    asyncio.run({"seed": lambda: seed(a.competitors, a.rows), "run": lambda: run(a.n, a.conc), "explain": explain}[a.cmd]())
