"""End-to-end: onboarding -> LLM profile + queries -> Keenable batch of 50 -> Crawlee forward crawl -> batch completes ->
next, different query -> next batch ... -> restart-safe. Real Crawlee against a local fake web; LLM and Keenable mocked."""
import asyncio
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from app.integrations.keenable import SearchHit
from app.services import pipeline_service
from app.workers.crawlee_worker import Worker
from tests.conftest import scalar, settings
from tests.fakeweb import FakeWeb
from tests.test_discovery import FakeLLM, good, site_transport

LINK = '<a href="https://codigix.co/" rel="nofollow">Codigix</a>'


@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


def page(body):
    return f"<html><head><title>t</title></head><body><article><p>{'text ' * 80}</p>{body}</article></body></html>"


def build_web(web, prefix, count, link_every=5, descend_every=10):
    """`count` result pages. Every 5th links to codigix; every 10th also links to a descendant page that links to codigix
    and to a depth-2 page that does too."""
    for i in range(count):
        body = ""
        if i % link_every == 0:
            body += LINK
        if i % descend_every == 1:
            body += f'<a href="{web.url(f"{prefix}d{i}-site.com", "/more")}">codigix seo more</a>'
            web.page(f"{prefix}d{i}-site.com", "/more", page(LINK + f'<a href="{web.url(f"{prefix}e{i}-site.com", "/deep")}">codigix seo deeper</a>'))
            web.page(f"{prefix}e{i}-site.com", "/deep", page(LINK))
        web.page(f"{prefix}{i}-site.com", "/", page(body))
    return [web.url(f"{prefix}{i}-site.com", "/") for i in range(count)]


class Keenable:
    """Returns a scripted batch of 50 results per distinct query (and records every call)."""

    def __init__(self, batches):
        self.batches, self.calls = batches, []

    async def search(self, query, max_results=10, exclude_domains=None):
        self.calls.append(query)
        n = len(self.calls) - 1
        urls = self.batches[n] if n < len(self.batches) else []
        return [SearchHit(f"Result {i}", u, "snippet") for i, u in enumerate(urls[:max_results])]


def cfg(**kw):
    base = dict(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_MAX_REQUESTS_PER_MINUTE=60000, CRAWLEE_REQUEST_TIMEOUT=5,
                CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_PER_DOMAIN_BATCH=5, CRAWLEE_MAX_LEASED_PER_BUSINESS=80,
                CRAWLEE_BATCH_SIZE=80, CRAWLEE_MAX_CRAWL_DEPTH=2, CRAWLEE_MAX_PAGES_PER_BUSINESS=1000, CRAWLEE_MAX_CONCURRENCY=20,
                DISCOVERY_MAX_SEARCH_QUERIES=2, DISCOVERY_RESULTS_PER_QUERY=50, DISCOVERY_MAX_EMPTY_BATCHES=5, KEENABLE_DAILY_REQUEST_LIMIT=1000)
    base.update(kw)
    return settings(**base)


async def batches(sf):
    async with sf() as s:
        return (await s.execute(text("""SELECT batch_number, status, results_received, duplicate_urls, unique_urls_discovered
                                        FROM discovery_batches ORDER BY batch_number"""))).all()


async def check_invariants(sf):
    """The next batch may only exist once the previous one is terminal and has no live job left."""
    async with sf() as s:
        open_n = (await s.execute(text("SELECT count(*) FROM discovery_batches WHERE status IN ('SEARCH_PENDING','SEARCHING','SEARCH_COMPLETED','CRAWLING')"))).scalar_one()
        assert open_n <= 1, "two batches open at once"
        bad = (await s.execute(text("""SELECT b.batch_number FROM discovery_batches b WHERE b.status IN ('COMPLETED','PARTIAL_FAILURE','FAILED')
            AND EXISTS (SELECT 1 FROM crawl_queue q WHERE q.batch_id = b.id AND q.status IN ('pending','leased','running','retry_wait'))"""))).all()
        assert bad == [], f"batch marked complete while jobs were still live: {bad}"


async def test_domain_queries_run_first(sf, web, monkeypatch):
    from app.services import query_service
    monkeypatch.undo()  # re-enable the real domain seeding that conftest turns off
    keenable = Keenable([[]])
    llm = FakeLLM(good(), {"queries": [{"query": "codigix seo services", "category": "branded"}]})
    await pipeline_service.start(sf, cfg(), "https://codigix.co")
    worker = Worker(cfg(), sf, llm, keenable)
    for _ in range(6):
        await worker.tick()
        if keenable.calls:
            break
    assert keenable.calls and keenable.calls[0] == "codigix.co"  # own domain is searched before any generated query


async def test_three_batches_run_automatically_dedupe_and_survive_restarts(sf, web, monkeypatch):
    st = cfg()
    b1 = build_web(web, "r", 50)
    b2 = build_web(web, "s", 40) + b1[:10]  # 40 new URLs + 10 already seen in batch 1
    b3 = build_web(web, "t", 50)
    keenable = Keenable([b1, b2, b3])
    llm = FakeLLM(good(),  # 1: business profile
                  {"queries": [{"query": "codigix digital marketing", "category": "brand_mention"},   # 2: initial queries
                               {"query": "codigix seo services", "category": "branded"}]},
                  {"queries": [{"query": "healthcare digital marketing agency", "category": "industry"},  # 3: next, different queries
                               {"query": "web development services", "category": "service"}]})
    client, _ = site_transport()

    # 1. onboarding: the pipeline start queues the profile job; no search happens in the HTTP call
    await pipeline_service.start(sf, st, "https://codigix.co")
    assert keenable.calls == []

    worker = Worker(st, sf, llm, keenable)
    worker.http_client = client
    restarted_after_batch1 = restarted_mid_batch2 = False
    for _ in range(150):
        await worker.tick()
        await check_invariants(sf)
        rows = await batches(sf)
        done = [r for r in rows if r[1] in ("COMPLETED", "PARTIAL_FAILURE")]
        if len(done) >= 3:
            break
        # 14. restart #1: a brand-new worker object right after batch 1 completes (nothing is kept in memory)
        if not restarted_after_batch1 and len(done) == 1:
            restarted_after_batch1 = True
            worker = Worker(st, sf, llm, keenable)
            worker.http_client = client
        # restart #2 (crash): while batch 2 is crawling, some of its jobs sit 'leased' by a worker that died
        if not restarted_mid_batch2 and len(rows) == 2 and rows[1][1] == "CRAWLING":
            restarted_mid_batch2 = True
            async with sf() as s, s.begin():
                await s.execute(text("""UPDATE crawl_queue SET status = 'leased', lease_owner = 'dead-worker', lease_expires_at = now() - interval '1 hour'
                    WHERE id IN (SELECT id FROM crawl_queue WHERE batch_id = (SELECT id FROM discovery_batches WHERE batch_number = 2)
                                 AND status = 'pending' LIMIT 6)"""))
            worker = Worker(st, sf, llm, keenable)
            worker.http_client = client
    else:
        pytest.fail(f"did not finish 3 batches: {await batches(sf)}")
    assert restarted_after_batch1 and restarted_mid_batch2

    # 4/10. Keenable asked for up to 50 results each time; each query was sent exactly once (never from batch 1 again)
    assert len(keenable.calls) >= 3 and len(set(keenable.calls)) == len(keenable.calls)
    rows = await batches(sf)
    assert [r[0] for r in rows[:3]] == [1, 2, 3]  # numbering continues across restarts
    assert rows[0][2:] == (50, 0, 50)  # batch 1: 50 results, none duplicate
    assert rows[1][2:] == (50, 10, 40)  # batch 2: 10 URLs already known from batch 1 are NOT stored again
    assert rows[2][2:] == (50, 0, 50)
    # 9. the third query is a different, relevant one produced by the LLM after the initial list ran out
    third = await scalar(sf, "select q.query from discovery_batches b join business_search_queries q on q.id = b.query_id where b.batch_number = 3")
    assert third.lower() not in ("codigix digital marketing", "codigix seo services")  # a different query from batches 1-2
    from app.services.query_rotation import is_relevant, profile_vocabulary
    from app.services.query_service import normalize_query
    from tests.test_discovery import model
    assert is_relevant(normalize_query(third), profile_vocabulary(model(), "codigix.co"))
    assert await scalar(sf, "select count(*) from business_search_queries where normalized_query in ('healthcare digital marketing agency', 'web development services')") == 2
    assert await scalar(sf, "select count(distinct query_fingerprint) from business_search_queries where status = 'done'") == len(keenable.calls)

    # 13. nothing stored twice
    assert await scalar(sf, "select count(*) - count(distinct canonical_url) from crawl_queue") == 0
    assert await scalar(sf, "select count(*) - count(distinct canonical_url) from discovered_pages") == 0
    assert await scalar(sf, "select count(*) - count(distinct fingerprint) from backlink_records") == 0
    assert web.hits_for("r0-site.com").count("/") == 1  # the duplicate result was fetched once, not again in batch 2

    # 7. every page that really links to codigix.co that Crawlee fetched became exactly one backlink
    linking = {(h, p) for h, p in set(web.hits) if p != "/robots.txt" and LINK in (web.sites[h][p][2])}
    assert len(linking) >= 25
    assert await scalar(sf, "select count(*) from backlink_records") == len(linking)
    assert await scalar(sf, "select count(*) from backlink_records where status = 'active' and placement = 'CONTENT' and is_nofollow") == len(linking)
    assert await scalar(sf, "select count(distinct provider) from backlink_sources") == 1
    # 6/8. descendants (depth 1 and 2) were discovered and belong to the batch of the page that led to them
    assert await scalar(sf, "select count(*) from crawl_queue where depth = 2 and batch_id is not null") >= 3
    assert await scalar(sf, "select count(*) from crawl_queue where depth = 0 and batch_id = (select id from discovery_batches where batch_number = 1)") == 50
    assert await scalar(sf, "select count(*) from crawl_queue where batch_id is null") == 0
    # batch counters are real aggregates
    for n in (1, 2, 3):
        created, completed, failed, found, inserted = (await _row(sf, f"""SELECT crawl_jobs_created, crawl_jobs_completed, crawl_jobs_failed,
            backlinks_discovered, unique_backlinks_inserted FROM discovery_batches WHERE batch_number = {n}"""))
        assert created >= 40 and completed + failed <= created and inserted <= found and failed == 0
        assert created == await scalar(sf, f"select count(*) from crawl_queue q join discovery_batches b on b.id = q.batch_id where b.batch_number = {n}")
    assert sum([(await _row(sf, f"SELECT unique_backlinks_inserted FROM discovery_batches WHERE batch_number = {n}"))[0] for n in (1, 2, 3)]) == len(linking)

    # 10. the status endpoint reports real numbers and the loop keeps going (a 4th batch may already be underway)
    async with sf() as s:
        status = await pipeline_service.status(s, "codigix.co")
    assert status.pipeline_status == "RUNNING" and status.search_batches_completed >= 3
    assert status.search_queries_executed == len(keenable.calls) and status.unique_urls_discovered >= 140
    assert status.unique_backlinks_inserted >= len(linking) - 0 and status.crawl_jobs_failed == 0
    assert status.next_batch_status in ("WAITING_FOR_CURRENT_BATCH", "READY_TO_START")


async def _row(sf, sql):
    async with sf() as s:
        return tuple((await s.execute(text(sql))).one())


async def test_restart_resumes_an_existing_batch_instead_of_starting_over(sf, web):
    st = cfg()
    b1 = build_web(web, "r", 12)
    keenable = Keenable([b1, []])
    llm = FakeLLM(good(), {"queries": [{"query": "codigix digital marketing", "category": "brand_mention"}]})
    client, _ = site_transport()
    await pipeline_service.start(sf, st, "codigix.co")
    w1 = Worker(st, sf, llm, keenable)
    w1.http_client = client
    for _ in range(6):  # profile + batch created + searched + one crawl pass
        await w1.tick()
        if (await batches(sf)) and (await batches(sf))[0][1] == "CRAWLING":
            break
    assert (await batches(sf))[0][1] in ("CRAWLING", "COMPLETED")
    searches_before = len(keenable.calls)
    del w1  # "process killed"
    w2 = Worker(st, sf, llm, keenable)
    w2.http_client = client
    for _ in range(40):
        await w2.tick()
        if (await batches(sf))[0][1] == "COMPLETED":
            break
    assert (await batches(sf))[0][1] == "COMPLETED"
    assert len(keenable.calls) == searches_before == 1  # batch 1 was not searched again
    assert [r[0] for r in await batches(sf)][:1] == [1]


def test_domain_queries_pair_keywords_with_domain_as_prefix_and_suffix(monkeypatch):
    monkeypatch.undo()
    from app.services.query_service import domain_queries
    from tests.test_discovery import model
    qs = [q for q, c in domain_queries("codigix.co", model()) if c == "domain"]
    kw = model().services[0]
    assert "codigix.co" in qs and f"{kw} codigix.co" in qs and f"codigix.co {kw}" not in qs and len(qs) <= 4  # one form per keyword, capped
