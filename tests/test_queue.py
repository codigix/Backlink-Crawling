import asyncio
from datetime import UTC, datetime, timedelta

from sqlalchemy import text

from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import onboarding_service
from tests.conftest import FakeProvider, scalar, settings

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)


async def biz(sf, url="https://codigix.co") -> int:
    await onboarding_service.onboard(sf, settings(), [FakeProvider(script=[[]])], url)
    return await scalar(sf, "select id from businesses where normalized_domain = :d", d=url.split("//")[1])


def item(url, ref="q:1", depth=0, provider="keenable", priority=70, qid=None):
    return svc.make_item(url, provider=provider, priority=priority, depth=depth, source_ref=ref, query_id=qid, title="t")


async def put(sf, bid, items, st=None):
    async with sf() as s, s.begin():
        return await queue.enqueue(s, bid, items, NOW, st or settings())


async def lease(sf, worker="w", now=NOW, st=None):
    async with sf() as s, s.begin():
        return await queue.lease(s, worker, now, st or settings())


async def test_same_url_from_two_queries_is_one_page_one_queue_row_two_sources(sf):
    b = await biz(sf)
    await put(sf, b, [item("https://x.example.org/a?utm_source=z", "q:1")])
    pages, rows = await put(sf, b, [item("http://www.x.example.org/a/#frag", "q:2")])  # same canonical URL
    assert (pages, rows) == (0, 0)
    assert await scalar(sf, "select count(*) from discovered_pages") == 1
    assert await scalar(sf, "select count(*) from crawl_queue") == 1
    assert await scalar(sf, "select count(*) from discovered_page_sources") == 2
    # duplicates inside a single call are collapsed too, attribution still recorded
    await put(sf, b, [item("https://y.example.org/", "q:3"), item("https://y.example.org", "q:4")])
    assert await scalar(sf, "select count(*) from crawl_queue where referring_domain = 'example.org'") == 2


async def test_requeue_existing_never_resets_state_but_can_raise_priority(sf):
    b = await biz(sf)
    await put(sf, b, [item("https://x.example.org/a", priority=40, depth=2)])
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status='completed', retry_count=0"))
    await put(sf, b, [item("https://x.example.org/a", priority=90, depth=0)])
    row = (await scalar(sf, "select concat_ws('|', status, priority, depth) from crawl_queue"))
    assert row == "completed|90|0"


async def test_budgets_per_business_and_per_domain(sf):
    b = await biz(sf)
    st = settings(CRAWLEE_MAX_PAGES_PER_BUSINESS=5, CRAWLEE_MAX_PAGES_PER_DOMAIN=2)
    await put(sf, b, [item(f"https://same.example.org/{i}") for i in range(6)], st)
    assert await scalar(sf, "select count(*) from crawl_queue") == 2  # per-domain cap
    await put(sf, b, [item(f"https://d{i}.com/") for i in range(10)], st)
    assert await scalar(sf, "select count(*) from crawl_queue") == 5  # budget of this (batchless) bucket; legacy setting still honoured


async def test_two_workers_never_lease_the_same_row(sf):
    b = await biz(sf)
    await put(sf, b, [item(f"https://d{i}.com/") for i in range(30)])
    st = settings(CRAWLEE_BATCH_SIZE=10, CRAWLEE_MAX_LEASED_PER_BUSINESS=100)
    batches = await asyncio.gather(*(lease(sf, f"w{i}", st=st) for i in range(5)))
    ids = [r.id for batch in batches for r in batch]
    assert len(ids) == len(set(ids)) and 0 < len(ids) <= 30
    assert await scalar(sf, "select count(*) from crawl_queue where status = 'leased'") == len(ids)
    assert await scalar(sf, "select count(distinct lease_owner) from crawl_queue where status = 'leased'") >= 1


async def test_fair_across_businesses_and_polite_per_domain(sf):
    a = await biz(sf, "https://aaa.com")
    c = await biz(sf, "https://ccc.com")
    await put(sf, a, [item(f"https://d{i}.com/") for i in range(40)])
    await put(sf, c, [item(f"https://e{i}.net/") for i in range(3)])
    got = await lease(sf, st=settings(CRAWLEE_BATCH_SIZE=10, CRAWLEE_MAX_LEASED_PER_BUSINESS=40))
    assert {r.business_id for r in got} == {a, c}  # the big business did not starve the small one
    assert sum(1 for r in got if r.business_id == c) == 3
    # same domain: at most CRAWLEE_PER_DOMAIN_BATCH per batch, and none while another job on it is active
    await put(sf, a, [item(f"https://one.org/{i}") for i in range(5)])
    got2 = await lease(sf, "w2", st=settings(CRAWLEE_BATCH_SIZE=50, CRAWLEE_MAX_LEASED_PER_BUSINESS=100, CRAWLEE_PER_DOMAIN_BATCH=2))
    assert sum(1 for r in got2 if r.referring_domain == "one.org") == 2
    got3 = await lease(sf, "w3", st=settings(CRAWLEE_BATCH_SIZE=50, CRAWLEE_MAX_LEASED_PER_BUSINESS=100))
    assert not any(r.referring_domain == "one.org" for r in got3)  # busy domain is left alone


async def test_per_business_concurrency_cap(sf):
    b = await biz(sf)
    await put(sf, b, [item(f"https://d{i}.com/") for i in range(30)])
    st = settings(CRAWLEE_BATCH_SIZE=50, CRAWLEE_MAX_LEASED_PER_BUSINESS=7)
    assert len(await lease(sf, "w1", st=st)) == 7
    assert await lease(sf, "w2", st=st) == []  # business already at its cap


async def test_priority_order(sf):
    b = await biz(sf)
    await put(sf, b, [item("https://low.com/", priority=10), item("https://high.com/", priority=95), item("https://mid.com/", priority=50)])
    got = await lease(sf, st=settings(CRAWLEE_BATCH_SIZE=1))
    assert got[0].referring_domain == "high.com"


async def test_crashed_worker_lease_is_recovered_and_poison_pages_stop(sf):
    b = await biz(sf)
    await put(sf, b, [item("https://x.example.org/a")])
    st = settings(CRAWLEE_MAX_RETRIES=2, CRAWLEE_LEASE_SECONDS=60)
    (row,) = await lease(sf, "dead-worker", st=st)
    later = NOW + timedelta(minutes=5)
    async with sf() as s, s.begin():
        rec, _ = await queue.recover_and_schedule(s, later, st)
    assert rec == 1
    assert await scalar(sf, "select concat_ws('|', status, retry_count, coalesce(lease_owner,'-')) from crawl_queue") == "retry_wait|1|-"
    again = await lease(sf, "w2", now=later, st=st)
    assert [r.id for r in again] == [row.id]  # eligible again, nothing lost
    for i in range(3):  # a page that keeps killing workers eventually fails instead of looping forever
        async with sf() as s, s.begin():
            await queue.recover_and_schedule(s, later + timedelta(hours=i + 1), st)
        await lease(sf, "w", now=later + timedelta(hours=i + 1), st=st)
    async with sf() as s, s.begin():
        await queue.recover_and_schedule(s, later + timedelta(days=1), st)
    assert await scalar(sf, "select status from crawl_queue") == "failed"


async def test_finish_states_and_recrawl_reschedules_the_same_row(sf):
    b = await biz(sf)
    urls = [f"https://s{i}.example.org/" for i in range(6)]
    await put(sf, b, [item(u) for u in urls])
    st = settings(CRAWLEE_MAX_RETRIES=2, CRAWLEE_RECRAWL_DAYS=30, CRAWLEE_RETRY_BACKOFF_SECONDS=100,
                  CRAWLEE_MAX_LEASED_PER_BUSINESS=10, CRAWLEE_PER_DOMAIN_BATCH=10)
    now = datetime.now(UTC)
    rows = sorted(await lease(sf, "w1", now=now, st=st), key=lambda r: r.id)
    plan = ["ok", "http_transient", "blocked", "skipped", "failed", "timeout"]
    async with sf() as s, s.begin():
        got = [await queue.finish(s, r.id, outcome=o, http_status=200, error=None, now=now, retry_count=0, settings=st,
                                  worker_id=r.lease_owner, lease_gen=r.lease_gen)
               for r, o in zip(rows, plan)]
    assert got == ["completed", "retry_wait", "blocked", "skipped", "failed", "retry_wait"]
    assert await scalar(sf, "select next_crawl_at - :n from crawl_queue where id = :i", n=now, i=rows[0].id) == timedelta(days=30)
    assert await scalar(sf, "select next_crawl_at - :n from crawl_queue where id = :i", n=now, i=rows[1].id) == timedelta(seconds=100)
    for rc, exp_status in ((1, "retry_wait"), (2, "failed")):  # exponential backoff, then give up after CRAWLEE_MAX_RETRIES
        async with sf() as s, s.begin():
            await s.execute(text("UPDATE crawl_queue SET next_crawl_at = :n WHERE id = :i"), {"n": now, "i": rows[1].id})
        [r1] = await lease(sf, "w1", now=now, st=st)
        async with sf() as s, s.begin():
            assert await queue.finish(s, rows[1].id, outcome="timeout", http_status=None, error="t", now=now, retry_count=rc,
                                      settings=st, worker_id="w1", lease_gen=r1.lease_gen) == exp_status
    # due re-crawl: the SAME row goes back to pending; no second row is created
    async with sf() as s, s.begin():
        _, due = await queue.recover_and_schedule(s, now + timedelta(days=31), st)
    assert due == 1 and await scalar(sf, "select count(*) from crawl_queue") == 6
    assert await scalar(sf, "select status from crawl_queue where id = :i", i=rows[0].id) == "pending"


async def test_shutdown_releases_unfinished_leases(sf):
    b = await biz(sf)
    await put(sf, b, [item("https://x.example.org/a"), item("https://y.example.org/a")])
    got = await lease(sf, "w1", now=datetime.now(UTC))
    async with sf() as s, s.begin():
        await queue.release_unfinished(s, "w1", [r.id for r in got], {r.id: r.lease_gen for r in got})
    assert await scalar(sf, "select count(*) from crawl_queue where status = 'pending' and lease_owner is null") == 2


async def test_urls_with_private_hosts_are_never_queued(sf):
    b = await biz(sf)
    for bad in ("http://127.0.0.1/", "http://localhost/x", "http://10.0.0.5/", "http://169.254.169.254/latest/meta-data",
                "http://[::1]/", "http://intranet.local/", "file:///etc/passwd", "http://nodots/"):
        assert item(bad) is None, bad


def test_only_adult_sites_are_refused_for_crawling():
    from app.utils.netsafe import crawlable_url
    for ok in ("https://linkedin.com/company/x", "https://glassdoor.com/a", "https://tumblr.com/b", "https://youtube.com/w",
               "https://essex.ac.uk/p", "https://sussex.com/p", "https://facebook.com/x"):
        assert crawlable_url(ok), ok
    for bad in ("https://pornhub.com/v", "https://some-xxx-site.net/a", "https://free.sex.example.com/a", "https://onlyfans.com/u"):
        assert not crawlable_url(bad), bad
