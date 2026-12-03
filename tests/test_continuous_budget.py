"""A page budget is a per-batch boundary, never a lifetime stop: the next Keenable search starts by itself, forever."""
import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from app.integrations.base import ProviderRateLimited
from app.integrations.keenable import SearchHit
from app.repositories import business_repository as repo
from app.services import coordinator, pipeline_service, query_service
from app.workers.crawlee_worker import Worker
from tests.conftest import scalar, settings
from tests.fakeweb import FakeWeb
from tests.test_continuous_loop import Keenable, build_web, cfg, check_invariants
from tests.test_discovery import FakeKeenable, FakeLLM, biz, good, model, save, seed_profile, site_transport, step

HIT = lambda u: SearchHit("T", u, "snippet")  # noqa: E731


async def done_batch_jobs(sf):
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'completed'"))


async def seed_other(sf, domain, queries):
    async with sf() as s, s.begin():
        b, _ = await repo.get_or_create(s, domain, domain, f"https://{domain}")
    await save(sf, b.id, model())
    async with sf() as s:
        h, pid = (await s.execute(text("select profile_hash, id from business_profiles where business_id = :b"), {"b": b.id})).one()
    async with sf() as s, s.begin():
        await query_service.save_queries(s, b.id, h, [(q, "branded") for q in queries], datetime.now(UTC), profile_id=pid)
        await coordinator.ensure_state(s, b.id)
    return b.id


# ---- the reported scenario: EXHAUSTED at the page budget, 26 queries pending ----
async def test_legacy_exhausted_business_resumes_and_pending_queries_run_without_manual_action(sf):
    bid = await seed_profile(sf, [f"query number {i}" for i in range(26)])
    async with sf() as s, s.begin():  # the stuck state an older version left behind
        await coordinator.set_state(s, bid, "EXHAUSTED", "page budget reached (500/500)")
    k = FakeKeenable(lambda q: [HIT("https://" + q.replace(" ", "-") + ".org/p")])
    await step(sf, k, n=3, CRAWLEE_MAX_PAGES_PER_BATCH=5)
    assert await scalar(sf, "select status from pipeline_states") == "RUNNING"
    assert len(k.calls) == 1 and await scalar(sf, "select count(*) from business_search_queries where status = 'pending'") == 25
    for _ in range(3):  # batches keep rotating through the remaining queries
        await done_batch_jobs(sf)
        await step(sf, k, n=3, CRAWLEE_MAX_PAGES_PER_BATCH=5)
    assert len(k.calls) == 4 and len({c[0] for c in k.calls}) == 4


async def test_budget_is_per_batch_lifetime_keeps_growing_and_batch_marks_budget_reached(sf):
    await seed_profile(sf, ["q1", "q2", "q3"])
    k = FakeKeenable(lambda q: [HIT(f"https://{q}-{i}.org/p") for i in range(6)])
    kw = dict(CRAWLEE_MAX_PAGES_PER_BATCH=3)
    await step(sf, k, n=2, **kw)
    assert await scalar(sf, "select count(*) from crawl_queue where batch_id = 1") == 3  # 6 results, budget 3
    assert await scalar(sf, "select budget_reached_at is not null and page_budget = 3 from discovery_batches where batch_number = 1")
    await done_batch_jobs(sf)
    await step(sf, k, n=3, **kw)  # batch 1 completes, batch 2 starts: its OWN 3 pages although lifetime is already 3
    await done_batch_jobs(sf)
    await step(sf, k, n=3, **kw)
    assert await scalar(sf, "select count(*) from crawl_queue") == 9  # lifetime grew past the per-batch budget
    assert await scalar(sf, "select max(c) from (select count(*) c from crawl_queue group by batch_id) x") == 3
    assert await scalar(sf, "select status from pipeline_states") == "RUNNING"
    assert await scalar(sf, "select count(*) from discovery_batches") == 3


async def test_legacy_setting_still_sets_the_budget_when_new_one_unset():
    assert settings(CRAWLEE_MAX_PAGES_PER_BUSINESS=7).page_budget == 7
    assert settings(CRAWLEE_MAX_PAGES_PER_BUSINESS=7, CRAWLEE_MAX_PAGES_PER_BATCH=2).page_budget == 2


# ---- query lifecycle ----
async def test_used_queries_are_reused_only_after_cooldown_never_in_a_tight_loop(sf):
    await seed_profile(sf, ["only query"])
    k = FakeKeenable([HIT("https://a.org/p")])
    await step(sf, k, n=2, DISCOVERY_QUERY_COOLDOWN_HOURS=48)
    await done_batch_jobs(sf)
    await step(sf, k, n=10, DISCOVERY_QUERY_COOLDOWN_HOURS=48, DISCOVERY_MAX_QUERIES_PER_PROFILE=1)  # hourly clock: 10h < 48h
    assert len(k.calls) == 1 and await scalar(sf, "select status from pipeline_states") == "RUNNING"
    assert await scalar(sf, "select next_attempt_at is not null from pipeline_states")  # waiting, not polling Keenable
    await coordinator.coordinate_once(sf, settings(DISCOVERY_QUERY_COOLDOWN_HOURS=48, DISCOVERY_MAX_QUERIES_PER_PROFILE=1), None, k,
                                      datetime.now(UTC) + timedelta(hours=60))  # cooldown over: the same query is claimed again
    assert await scalar(sf, "select is_rediscovery from business_search_queries")
    assert await scalar(sf, "select count(*) from discovery_batches") == 2


async def test_new_queries_are_generated_when_all_are_used_and_duplicates_are_ignored(sf):
    await seed_profile(sf, ["codigix seo services"])
    k = FakeKeenable([HIT("https://a.org/p")])
    llm = FakeLLM({"queries": [{"query": "codigix seo services", "category": "branded"},  # duplicate fingerprint
                               {"query": "codigix web development", "category": "service"}]})
    await step(sf, k, n=2)
    await done_batch_jobs(sf)
    await step(sf, k, llm=llm, n=3)
    assert await scalar(sf, "select count(*) from business_search_queries where normalized_query = 'codigix seo services'") == 1
    assert len(k.calls) == 2 and k.calls[1][0] != "codigix seo services"  # a new query, not the duplicate


async def test_provider_rate_limit_backs_off_and_does_not_stop_business(sf):
    await seed_profile(sf, ["q1"])
    k = FakeKeenable(ProviderRateLimited("slow"))
    await step(sf, k, n=2)
    assert await scalar(sf, "select status from pipeline_states") == "RUNNING"
    assert await scalar(sf, "select next_attempt_at > now() from pipeline_states")
    assert await scalar(sf, "select status from business_search_queries") == "running"  # batch re-armed, query not lost


# ---- control states, concurrency, fairness, backpressure ----
async def test_paused_business_stays_paused(sf):
    bid = await seed_profile(sf, ["q1", "q2"])
    await pipeline_service.pause(sf, "codigix.co")
    k = FakeKeenable([HIT("https://a.org/p")])
    await step(sf, k, n=4)
    assert k.calls == [] and await scalar(sf, "select status from pipeline_states") == "PAUSED"


async def test_concurrent_coordinators_claim_one_query_and_one_batch(sf):
    await seed_profile(sf, [f"q{i}" for i in range(5)])
    k = FakeKeenable([HIT("https://a.org/p")])
    now = datetime.now(UTC)
    await asyncio.gather(*(coordinator.coordinate_once(sf, settings(), None, k, now) for _ in range(6)))
    assert await scalar(sf, "select count(*) from discovery_batches") == 1
    assert await scalar(sf, "select count(*) from business_search_queries where status = 'running'") == 1
    await asyncio.gather(*(coordinator.coordinate_once(sf, settings(), None, k, now) for _ in range(6)))
    assert len(k.calls) == 1  # the one batch was searched exactly once


async def test_businesses_rotate_and_one_at_budget_does_not_block_another(sf):
    a = await seed_profile(sf, ["a1", "a2"])
    b = await seed_other(sf, "other-biz.com", ["b1", "b2"])
    k = FakeKeenable(lambda q: [HIT(f"https://{q}-{i}.org/p") for i in range(8)])
    await step(sf, k, n=3, CRAWLEE_MAX_PAGES_PER_BATCH=2)
    assert await scalar(sf, "select count(distinct business_id) from discovery_batches") == 2
    assert await scalar(sf, "select count(*) from discovery_batches where budget_reached_at is not null") == 2
    await done_batch_jobs(sf)  # a and b both finish their budget-limited batch and both continue
    await step(sf, k, n=4, CRAWLEE_MAX_PAGES_PER_BATCH=2)
    assert await scalar(sf, "select min(n) from (select count(*) n from discovery_batches group by business_id) x") == 2


async def test_backpressure_waits_then_resumes_automatically(sf):
    bid = await seed_profile(sf, ["q1", "q2"])
    k = FakeKeenable([HIT("https://a.org/p"), HIT("https://b.org/p"), HIT("https://c.org/p")])
    await step(sf, k, n=2, CRAWLEE_MAX_PAGES_PER_BATCH=5)
    await done_batch_jobs(sf)
    async with sf() as s, s.begin():  # 3 unrelated queued jobs (an earlier backlog)
        await s.execute(text("""UPDATE crawl_queue SET status = 'pending', batch_id = NULL"""))
    st = dict(CRAWLEE_MAX_PAGES_PER_BATCH=5, CRAWLEE_MAX_QUEUED_PER_BUSINESS=2)
    await step(sf, k, n=3, **st)
    assert len(k.calls) == 1 and "backlog" in await scalar(sf, "select reason from pipeline_states")
    assert await scalar(sf, "select status from pipeline_states") == "RUNNING"
    await done_batch_jobs(sf)  # workers drained the queue
    await coordinator.coordinate_once(sf, settings(**st), None, k, datetime.now(UTC) + timedelta(hours=10))
    await coordinator.coordinate_once(sf, settings(**st), None, k, datetime.now(UTC) + timedelta(hours=10))
    assert len(k.calls) == 2


async def test_status_endpoint_distinguishes_working_from_idle(sf):
    await seed_profile(sf, ["q1"])
    k = FakeKeenable([HIT("https://a.org/p"), HIT("https://b.org/p")])
    await step(sf, k, n=2, CRAWLEE_MAX_PAGES_PER_BATCH=5)
    async with sf() as s:
        st = await pipeline_service.status(s, "codigix.co")
    assert st.activity == "CRAWLING_BATCH" and st.page_budget_per_batch == 5
    assert (st.pages_in_current_batch, st.pages_remaining_in_batch, st.lifetime_pages, st.pending_queries) == (2, 3, 2, 0)


# ---- end to end: three consecutive budget-limited batches through the real worker and Crawlee ----
@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


async def test_three_budget_limited_batches_rotate_automatically(sf, web):
    st = cfg(CRAWLEE_MAX_PAGES_PER_BATCH=5, DISCOVERY_RESULTS_PER_QUERY=8)
    urls = [build_web(web, p, 8, link_every=2) for p in ("r", "s", "t")]
    keenable = Keenable(urls)
    llm = FakeLLM(good(), {"queries": [{"query": "codigix digital marketing", "category": "brand_mention"},
                                       {"query": "codigix seo services", "category": "branded"}]},
                  {"queries": [{"query": "healthcare digital marketing agency", "category": "industry"}]})
    client, _ = site_transport()
    await pipeline_service.start(sf, st, "https://codigix.co")
    worker = Worker(st, sf, llm, keenable)
    worker.http_client = client
    for _ in range(200):  # no SQL, no restart: only ticks
        await worker.tick()
        await check_invariants(sf)
        if await scalar(sf, "select count(*) from discovery_batches where status in ('COMPLETED','PARTIAL_FAILURE')") >= 3:
            break
    else:
        pytest.fail("batches did not rotate")
    assert await scalar(sf, "select status from pipeline_states") == "RUNNING"  # never EXHAUSTED
    assert await scalar(sf, "select max(c) from (select count(*) c from crawl_queue group by batch_id) x") <= 5  # per-batch budget held
    assert await scalar(sf, "select count(*) from discovery_batches where budget_reached_at is not null") >= 2
    assert await scalar(sf, "select count(*) from crawl_queue") > 5  # lifetime exceeded one budget
    assert len(set(keenable.calls)) == len(keenable.calls) >= 3  # batch 2 and 3 searches started by themselves
    assert await scalar(sf, "select count(*) - count(distinct fingerprint) from backlink_records") == 0
    assert await scalar(sf, "select count(*) from backlink_records") > 0
