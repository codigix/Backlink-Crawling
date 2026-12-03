"""Local index benchmark: builds a large synthetic dataset in a SCRATCH database, then times the hot queries
with and without their indexes (EXPLAIN (ANALYZE, BUFFERS)). Never touches backlink_finder or production.

    .venv\\Scripts\\python.exe scripts\\benchmark_queries.py [backlinks=500000]
"""
import asyncio
import json
import sys

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.models import Base

BENCH_DB = "backlink_finder_bench"
ADMIN = "postgresql+asyncpg://postgres:postgres@localhost:5432/postgres"
URL = f"postgresql+asyncpg://postgres:postgres@localhost:5432/{BENCH_DB}"
assert make_url(URL).host == "localhost" and BENCH_DB.endswith("bench")  # safety: local scratch DB only

# (label, sql, index dropped for the "before" run, params)
QUERIES = [
    ("backlinks page (business 7, deep page)", "SELECT * FROM backlink_records WHERE business_id = 7 ORDER BY last_seen DESC, id DESC LIMIT 50 OFFSET 2000",
     "ix_backlink_business_recent"),
    ("referring domains top 50", "SELECT * FROM referring_domains WHERE business_id = 7 ORDER BY backlinks_count DESC NULLS LAST, id LIMIT 50",
     "ix_refdomain_rank"),
    ("verify: links on one source page", "SELECT id, status FROM backlink_records WHERE business_id = 7 AND normalized_source_url = 'd12.org/p12'",
     "ix_backlink_business_srcurl"),
    ("crawl lease candidates", "SELECT id FROM crawl_queue WHERE business_id = 7 AND status IN ('pending','retry_wait') AND next_crawl_at <= now() "
     "ORDER BY priority DESC, next_crawl_at, id LIMIT 20", "ix_crawl_eligible"),
    ("crawl URL listing (business 7)", "SELECT * FROM crawl_queue WHERE business_id = 7 ORDER BY id DESC LIMIT 50 OFFSET 100", "ix_crawl_business_recent"),
]


async def explain(conn, sql):
    raw = (await conn.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql))).scalar_one()
    p = (raw if isinstance(raw, list) else json.loads(raw))[0]
    nodes = []

    def walk(n):
        nodes.append(n)
        [walk(c) for c in n.get("Plans", [])]

    walk(p["Plan"])
    scan = next((n for n in nodes if "Scan" in n["Node Type"]), nodes[0])
    hit = sum(n.get("Shared Hit Blocks", 0) for n in nodes[:1])
    read = sum(n.get("Shared Read Blocks", 0) for n in nodes[:1])
    return p["Execution Time"], scan["Node Type"], scan.get("Index Name", "-"), "Sort" in {n["Node Type"] for n in nodes}, hit, read


async def main(n_backlinks: int) -> None:
    admin = create_async_engine(ADMIN, isolation_level="AUTOCOMMIT")
    async with admin.connect() as c:
        await c.execute(text(f"DROP DATABASE IF EXISTS {BENCH_DB}"))
        await c.execute(text(f"CREATE DATABASE {BENCH_DB}"))
    await admin.dispose()
    eng = create_async_engine(URL, isolation_level="AUTOCOMMIT")
    async with eng.connect() as c:
        await c.run_sync(Base.metadata.create_all)
        print(f"loading {n_backlinks:,} backlinks over 50 businesses ...")
        await c.execute(text("INSERT INTO businesses (domain, original_url, normalized_domain) SELECT 'b'||i||'.com','x','b'||i||'.com' FROM generate_series(1,50) i"))
        await c.execute(text("""INSERT INTO backlink_records (business_id, source_url, destination_url, source_domain, destination_domain, first_seen, last_seen,
                fingerprint, normalized_source_url, normalized_target_url, status)
            SELECT 1 + (g % 50), 'https://d'||(g % 5000)||'.org/p'||g, 'https://b/', 'd'||(g % 5000)||'.org', 'b', now(), now() - (g||' seconds')::interval,
                   md5(g::text)||md5((g+1)::text), 'd'||(g % 5000)||'.org/p'||g, 'b', 'active' FROM generate_series(1, :n) g"""), {"n": n_backlinks})
        await c.execute(text("""INSERT INTO referring_domains (business_id, referring_domain, backlinks_count)
            SELECT 1 + (g % 50), 'd'||g||'.org', (g * 7919) % 1000 FROM generate_series(1, :n) g"""), {"n": n_backlinks // 10})
        await c.execute(text("""INSERT INTO crawl_queue (business_id, url, canonical_url, referring_domain, provider, priority, depth, status, next_crawl_at, first_discovered_at)
            SELECT 1 + (g % 50), 'https://q'||g||'.org/', 'q'||g||'.org/', 'q'||g||'.org', 'keenable', 20 + g % 70, g % 4,
                   CASE WHEN g % 5 = 0 THEN 'completed' ELSE 'pending' END, now() - (g % 1000 || ' seconds')::interval, now()
            FROM generate_series(1, :n) g"""), {"n": n_backlinks // 5})
        await c.execute(text("ANALYZE"))
        print(f"{'query':42} {'no index ms':>12} {'with index ms':>14}   plan with index")
        for label, sql, idx in QUERIES:
            defn = (await c.execute(text("SELECT indexdef FROM pg_indexes WHERE indexname = :i"), {"i": idx})).scalar_one()
            await c.execute(text(f"DROP INDEX {idx}"))
            await c.execute(text("ANALYZE"))
            before = await explain(c, sql)
            await c.execute(text(defn))
            await c.execute(text("ANALYZE"))
            after = await explain(c, sql)
            print(f"{label:42} {before[0]:12.2f} {after[0]:14.2f}   {after[1]} {after[2]}{' +Sort' if after[3] else ''} (buffers hit/read {after[4]}/{after[5]}; before: {before[1]}, {before[4] + before[5]} buffers)")
    await eng.dispose()


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 500_000))
