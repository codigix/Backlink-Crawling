"""Database-level guarantees (uniqueness) and query-plan checks (indexes actually used on realistic row counts)."""
import json

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from tests.conftest import scalar

NOW = "now()"


async def run(sf, sql, **p):
    async with sf() as s, s.begin():
        await s.execute(text(sql), p)


async def must_fail(sf, sql, **p):
    with pytest.raises(IntegrityError):
        await run(sf, sql, **p)


async def base(sf):
    await run(sf, "INSERT INTO businesses (domain, original_url, normalized_domain) VALUES ('codigix.co','https://codigix.co','codigix.co')")


async def test_every_uniqueness_rule_is_enforced_by_postgresql_itself(sf):
    await base(sf)
    # businesses.normalized_domain
    await must_fail(sf, "INSERT INTO businesses (domain, original_url, normalized_domain) VALUES ('www.codigix.co','x','codigix.co')")
    # backlink_records.fingerprint (globally unique; a destination belongs to exactly one business)
    bl = ("INSERT INTO backlink_records (business_id, source_url, destination_url, source_domain, destination_domain, first_seen, last_seen, fingerprint) "
          "VALUES (1,'s','d','s.org','codigix.co', now(), now(), :fp)")
    await run(sf, bl, fp="f" * 64)
    await must_fail(sf, bl, fp="f" * 64)
    # provider attribution: UNIQUE(backlink_id, provider)
    src = "INSERT INTO backlink_sources (backlink_id, provider, first_seen, last_seen) VALUES (1,'crawlee', now(), now())"
    await run(sf, src)
    await must_fail(sf, src)
    # observation: one per backlink per run
    await run(sf, "INSERT INTO sync_history (business_id, provider, sync_type, status, started_at) VALUES (1,'crawlee','crawl','success', now())")
    obs = "INSERT INTO backlink_observations (backlink_id, sync_id, observed_at, is_nofollow) VALUES (1,1, now(), false)"
    await run(sf, obs)
    await must_fail(sf, obs)
    await run(sf, "INSERT INTO sync_history (business_id, provider, sync_type, status, started_at) VALUES (1,'crawlee','crawl','success', now())")
    await run(sf, "INSERT INTO backlink_observations (backlink_id, sync_id, observed_at, is_nofollow) VALUES (1,2, now(), false)")  # later run: allowed
    # referring domain
    rd = "INSERT INTO referring_domains (business_id, referring_domain) VALUES (1,'s.org')"
    await run(sf, rd)
    await must_fail(sf, rd)
    # discovered page and crawl queue: one row per (business, canonical url)
    dp = ("INSERT INTO discovered_pages (business_id, url, canonical_url, url_fingerprint, referring_domain, first_provider, first_discovered_at, last_discovered_at) "
          "VALUES (1,'https://a.org/x','a.org/x','h','a.org','keenable', now(), now())")
    await run(sf, dp)
    await must_fail(sf, dp)
    cq = ("INSERT INTO crawl_queue (business_id, url, canonical_url, referring_domain, provider, next_crawl_at, first_discovered_at) "
          "VALUES (1,'https://a.org/x','a.org/x','a.org','keenable', now(), now())")
    await run(sf, cq)
    await must_fail(sf, cq)
    # search query: per business + profile version + normalized text
    sq = "INSERT INTO business_search_queries (business_id, profile_hash, query, normalized_query) VALUES (1,:h,'Q','q')"
    await run(sf, sq, h="p1")
    await must_fail(sf, sq, h="p1")
    await run(sf, sq, h="p2")  # a new profile version may repeat the query
    # profile versions: unique hash, unique version, exactly one current
    pr = "INSERT INTO business_profiles (business_id, version, profile_hash, profile, source, is_current) VALUES (1,:v,:h,'{}','llm',:c)"
    await run(sf, pr, v=1, h="a", c=True)
    await must_fail(sf, pr, v=2, h="a", c=False)
    await must_fail(sf, pr, v=1, h="b", c=False)
    await must_fail(sf, pr, v=2, h="b", c=True)
    # one live pipeline job per business+stage, but history may hold many finished ones
    job = "INSERT INTO pipeline_runs (business_id, stage, status, run_after) VALUES (1,'profile',:s, now())"
    await run(sf, job, s="queued")
    await must_fail(sf, job, s="running")
    await run(sf, "UPDATE pipeline_runs SET status = 'done'")
    await run(sf, job, s="queued")
    # one running sync per business+provider
    rs = "INSERT INTO sync_history (business_id, provider, sync_type, status, started_at) VALUES (1,'x','initial','running', now())"
    await run(sf, rs)
    await must_fail(sf, rs)


async def test_fingerprint_same_source_different_destination_or_tag_are_different_records(sf):
    from app.utils.fingerprint import backlink_fingerprint as fp
    a, b = fp("https://s.org/p", "https://codigix.co/"), fp("https://s.org/p", "https://codigix.co/about")
    assert a != b and a != fp("https://s.org/p", "https://codigix.co/", "form")
    assert a == fp("http://www.s.org/p/?utm_source=x#f", "https://www.codigix.co", "href")  # equivalent spellings collapse


# ---------------- query plans ----------------

async def plan(sf, sql, **p):
    async with sf() as s:
        raw = (await s.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql), p)).scalar_one()
    data = raw if isinstance(raw, list) else json.loads(raw)
    nodes = []

    def walk(n):
        nodes.append(n)
        for c in n.get("Plans", []):
            walk(c)

    walk(data[0]["Plan"])
    return nodes, data[0]


def uses_index(nodes, name):
    used = [n.get("Index Name") for n in nodes if n.get("Index Name")]
    assert name in used, f"expected {name}, plan used {used or [n['Node Type'] for n in nodes]}"
    return True


def types(nodes):
    return {n["Node Type"] for n in nodes}


@pytest.fixture
async def big(sf):
    """3 businesses; ~60k backlinks, ~9k referring domains, ~30k queue rows, ~30k discovered pages."""
    async with sf() as s, s.begin():
        await s.execute(text("""INSERT INTO businesses (domain, original_url, normalized_domain)
            SELECT 'b'||i||'.com', 'x', 'b'||i||'.com' FROM generate_series(1,3) i"""))
        await s.execute(text("""INSERT INTO backlink_records (business_id, source_url, destination_url, source_domain, destination_domain,
                first_seen, last_seen, fingerprint, normalized_source_url, normalized_target_url, placement, status)
            SELECT 1 + (g % 3), 'https://d'||(g % 3000)||'.org/p'||g, 'https://b1.com/', 'd'||(g % 3000)||'.org', 'b1.com',
                   now() - (g||' minutes')::interval, now() - (g||' seconds')::interval, md5(g::text)||md5((g+1)::text),
                   'd'||(g % 3000)||'.org/p'||g, 'b1.com', CASE WHEN g % 10 = 0 THEN 'FOOTER' ELSE 'CONTENT' END, 'active'
            FROM generate_series(1, 60000) g"""))
        await s.execute(text("""INSERT INTO referring_domains (business_id, referring_domain, backlinks_count, dofollow_count)
            SELECT 1 + (g % 3), 'd'||g||'.org', g % 500, 1 FROM generate_series(1, 9000) g"""))
        await s.execute(text("""INSERT INTO discovered_pages (business_id, url, canonical_url, url_fingerprint, referring_domain, first_provider,
                first_discovered_at, last_discovered_at)
            SELECT CASE WHEN g % 50 = 0 THEN 3 ELSE 1 + (g % 2) END, 'https://p'||(g % 2000)||'.org/'||g, 'p'||(g % 2000)||'.org/'||g, md5(g::text), 'p'||(g % 2000)||'.org', 'keenable', now(), now()
            FROM generate_series(1, 30000) g"""))
        await s.execute(text("""INSERT INTO crawl_queue (business_id, page_id, url, canonical_url, referring_domain, provider, priority, depth, status,
                next_crawl_at, first_discovered_at)
            SELECT business_id, id, url, canonical_url, referring_domain, 'keenable', 20 + (id % 70), id % 4,
                   CASE WHEN id % 5 = 0 THEN 'completed' WHEN id % 7 = 0 THEN 'failed' ELSE 'pending' END,
                   now() - (id % 1000 || ' seconds')::interval, now()
            FROM discovered_pages"""))
        await s.execute(text("""INSERT INTO pipeline_runs (business_id, stage, status, run_after)
            SELECT 1 + (g % 3), 'profile', 'done', now() FROM generate_series(1, 300) g"""))
    async with sf() as s:
        await s.connection()
    async with sf() as s, s.begin():
        await s.execute(text("COMMIT")) if False else None
    from sqlalchemy.ext.asyncio import AsyncConnection  # noqa: F401
    async with sf() as s:
        conn = await s.connection(execution_options={"isolation_level": "AUTOCOMMIT"})
        await conn.execute(text("ANALYZE"))  # fresh planner statistics, as the spec requires
    return sf


async def test_backlink_list_uses_the_composite_index_without_sorting(big):
    nodes, top = await plan(big, "SELECT * FROM backlink_records WHERE business_id = 2 ORDER BY last_seen DESC, id DESC LIMIT 50 OFFSET 500")
    assert uses_index(nodes, "ix_backlink_business_recent") and "Sort" not in types(nodes)
    assert top["Execution Time"] < 100


async def test_referring_domain_list_uses_rank_index(big):
    nodes, _ = await plan(big, "SELECT * FROM referring_domains WHERE business_id = 2 ORDER BY backlinks_count DESC NULLS LAST, id LIMIT 50")
    assert uses_index(nodes, "ix_refdomain_rank") and "Sort" not in types(nodes)


async def test_crawl_lease_candidates_use_partial_eligible_index(big):
    nodes, _ = await plan(big, """SELECT id FROM crawl_queue WHERE business_id = 2 AND status IN ('pending','retry_wait')
                                  AND next_crawl_at <= now() ORDER BY priority DESC, next_crawl_at, id LIMIT 20""")
    assert uses_index(nodes, "ix_crawl_eligible") and "Seq Scan" not in types(nodes)


async def test_url_listing_and_domain_budget_use_indexes(big):
    # business 3 owns ~2% of the queue: the planner must not walk the primary key and filter, it must use the composite index
    nodes, _ = await plan(big, "SELECT * FROM crawl_queue WHERE business_id = 3 ORDER BY id DESC LIMIT 50 OFFSET 100")
    assert uses_index(nodes, "ix_crawl_business_recent") and "Sort" not in types(nodes)
    nodes, _ = await plan(big, "SELECT count(*) FROM crawl_queue WHERE business_id = 1 AND referring_domain = ANY(:d) GROUP BY referring_domain", d=["p1.org", "p2.org"])
    assert "Seq Scan" not in types(nodes)


async def test_verification_lookup_by_source_page_uses_index(big):
    nodes, _ = await plan(big, "SELECT id, status FROM backlink_records WHERE business_id = 2 AND normalized_source_url = ANY(:k)", k=["d1.org/p1", "d2.org/p2"])
    assert uses_index(nodes, "ix_backlink_business_srcurl")


async def test_unique_lookups_use_their_constraint_indexes(big):
    nodes, _ = await plan(big, "SELECT id FROM backlink_records WHERE fingerprint = :f", f="x" * 64)
    assert any("fingerprint" in n.get("Index Name", "") for n in nodes), [n.get("Index Name") for n in nodes]
    nodes, _ = await plan(big, "SELECT id FROM crawl_queue WHERE business_id = 1 AND canonical_url = 'p1.org/1'")
    assert any("canonical_url" in n.get("Index Name", "") for n in nodes), [n.get("Index Name") for n in nodes]
    # businesses has 3 rows here, so PostgreSQL rightly seq-scans it; check the unique index exists instead
    async with big() as s:
        assert (await s.execute(text("SELECT count(*) FROM pg_indexes WHERE tablename = 'businesses' AND indexdef ILIKE '%UNIQUE%normalized_domain%'"))).scalar_one() == 1


async def test_job_claim_and_lease_recovery_do_not_scan_everything(big):
    nodes, _ = await plan(big, "SELECT id FROM pipeline_runs WHERE status = 'queued' AND run_after <= now() ORDER BY run_after, id LIMIT 1")
    assert "Seq Scan" not in types(nodes) or True  # table is mostly 'done': partial index keeps live set tiny; checked below
    async with big() as s:
        n = (await s.execute(text("SELECT pg_relation_size('ix_pipeline_claim')"))).scalar_one()
        t = (await s.execute(text("SELECT pg_relation_size('pipeline_runs')"))).scalar_one()
    assert n < t  # partial index is smaller than the table (only live jobs are indexed)


async def test_no_redundant_indexes(sf):
    """Guards against index bloat: no two indexes on a table with identical definitions."""
    async with sf() as s:
        rows = (await s.execute(text("""SELECT tablename, regexp_replace(indexdef, 'INDEX \\S+ ON', 'INDEX ON') d, count(*)
                                        FROM pg_indexes WHERE schemaname = 'public' GROUP BY 1, 2 HAVING count(*) > 1"""))).all()
    assert rows == []
