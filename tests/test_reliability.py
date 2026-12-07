"""Crawler reliability: event manager, robots crawl-delay, shared per-domain throttling, 403/401/429 handling, shutdown
interruption, Playwright through the real worker, and reconciled statistics. Local fake web only."""
import asyncio
import logging
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app.crawler import runner as runner_mod
from app.crawler import throttle
from app.repositories import crawl_queue_repository as queue
from app.repositories.crawl_queue_repository import QueueItem
from app.services import crawl_service as svc
from app.services.sync_service import utcnow
from tests.conftest import scalar, settings
from tests.fakeweb import FakeWeb
from tests.test_crawler_e2e import LINK, _rows, cfg, drain, html, setup


@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


async def last_stats(worker):
    """crawl_once returns the batch stats dict (None when nothing was leased)."""
    return await worker.crawl_once()


# ---------- event manager ----------
def test_explicit_event_manager_no_implicit_warning():
    from crawlee import service_locator
    from crawlee.crawlers import BeautifulSoupCrawler

    seen: list[str] = []

    class H(logging.Handler):
        def emit(self, r):
            seen.append(r.getMessage())

    lg = logging.getLogger("BeautifulSoupCrawler")
    h = H(logging.WARNING)
    lg.addHandler(h)
    try:
        from app.core.config import Settings
        s = Settings(CRAWLEE_PLAYWRIGHT_ENABLED=False)
        info = runner_mod.check_crawler_config(s)
        runner_mod.BeautifulSoupCrawler(http_client=runner_mod._make_http_client(s), **runner_mod._common_kwargs(s, 1))
    finally:
        lg.removeHandler(h)
    assert info["event_manager"] == "LocalEventManager"
    assert service_locator.get_event_manager() is runner_mod.event_manager()
    assert not [m for m in seen if "No event manager" in m]


# ---------- robots crawl-delay / throttle ----------
def test_robots_crawl_delay_and_retry_after_parsing():
    assert throttle.robots_crawl_delay("User-agent: *\nCrawl-delay: 7\nDisallow: /x") == 7.0
    assert throttle.robots_crawl_delay("User-agent: *\nDisallow: /x") is None
    now = datetime(2026, 1, 1, tzinfo=UTC)
    assert throttle.parse_retry_after("120", now) == 120.0
    assert throttle.parse_retry_after("Thu, 01 Jan 2026 00:01:00 GMT", now) == 60.0
    assert throttle.parse_retry_after("garbage", now) is None and throttle.parse_retry_after(None, now) is None


async def test_reserve_hands_out_increasing_slots_across_concurrent_workers(sf):
    st = settings(CRAWLEE_HOST_MIN_INTERVAL=1.0, CRAWLEE_MAX_INLINE_WAIT=10)
    res = await asyncio.gather(*(throttle.reserve(sf, st, "a-site.com", utcnow()) for _ in range(4)))
    waits = sorted(w for w, until in res)
    assert all(until is None for _, until in res)
    assert waits[0] < 0.5 and all(b - a > 0.6 for a, b in zip(waits, waits[1:]))  # ~0,1,2,3 s: never two requests in the same slot
    w, until = await throttle.reserve(sf, settings(CRAWLEE_HOST_MIN_INTERVAL=1.0, CRAWLEE_MAX_INLINE_WAIT=2), "a-site.com", utcnow())
    assert until is not None and w > 2  # too far ahead: deferred, slot NOT consumed
    assert await scalar(sf, "select count(*) from domain_throttle") == 1


async def test_robots_crawl_delay_defers_instead_of_hammering_and_stats_reconcile(sf, web):
    web.page("slow-site.com", "/robots.txt", "User-agent: *\nCrawl-delay: 30\n", headers={"Content-Type": "text/plain"})
    for p in ("/a", "/b"):
        web.page("slow-site.com", p, html(LINK))
    worker, _ = await setup(sf, web, [("slow-site.com", "/a"), ("slow-site.com", "/b")], cfg())
    stats = await worker.crawl_once()
    assert [p for p in web.hits_for("slow-site.com") if p != "/robots.txt"].__len__() == 1  # one fetched, the other waits its slot
    assert (stats["pages"], stats["deferred"], stats["failed"], stats["jobs"]) == (1, 1, 0, 2)
    assert stats["reconciled"] is True
    assert await scalar(sf, "select crawl_delay_s from domain_throttle where domain = 'slow-site.com'") == 30
    assert await scalar(sf, "select count(*) from crawl_queue where status = 'pending' and next_crawl_at > now() + interval '20 seconds'") == 1
    assert await scalar(sf, "select count(*) from crawl_attempts") == 1  # a deferral is not an attempt
    assert await worker.crawl_once() is None  # nothing due: the deferred job is not retried early


# ---------- access-denied / auth / rate limit ----------
async def test_403_is_requested_once_kept_blocked_and_never_called_no_backlink(sf, web):
    web.page("deny-site.com", "/p", "nope", status=403)
    web.page("ok-site.com", "/p", html(LINK))
    worker, _ = await setup(sf, web, [("deny-site.com", "/p"), ("ok-site.com", "/p")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await drain(worker, rounds=5)
    assert web.hits_for("deny-site.com") == ["/p"]  # exactly one request over five worker rounds
    assert await scalar(sf, "select status from crawl_queue where url like '%deny-site.com%'") == "blocked"
    assert await scalar(sf, "select retry_count from crawl_queue where url like '%deny-site.com%'") == 0
    assert await scalar(sf, "select page_state from crawl_attempts where http_status = 403") == "HTTP_403"
    assert await scalar(sf, "select count(*) from crawl_attempts where outcome <> 'ok' and page_state = 'NO_TARGET_LINK_FOUND'") == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 1  # the accessible page still counts


async def test_401_is_auth_required_not_no_backlink(sf, web):
    web.page("login-site.com", "/p", "login", status=401)
    worker, _ = await setup(sf, web, [("login-site.com", "/p")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await drain(worker, rounds=3)
    assert await scalar(sf, "select page_state from crawl_attempts") == "AUTH_REQUIRED"
    assert await scalar(sf, "select status from crawl_queue") == "blocked"
    assert web.hits_for("login-site.com") == ["/p"]


async def test_429_honours_retry_after_and_pauses_the_whole_domain(sf, web):
    web.page("rl-site.com", "/a", "slow down", status=429, headers={"Retry-After": "600"})
    web.page("rl-site.com", "/b", html(LINK))
    worker, _ = await setup(sf, web, [("rl-site.com", "/a"), ("rl-site.com", "/b")],
                            cfg(CRAWLEE_PER_DOMAIN_BATCH=1, CRAWLEE_RETRY_BACKOFF_SECONDS=1, CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await worker.crawl_once()
    first = web.hits_for("rl-site.com")
    assert first == ["/a"] or first == ["/b"]
    if first == ["/b"]:  # whichever was leased first: make the 429 one go next
        await drain(worker, rounds=1)
    await drain(worker, rounds=3)
    hits = web.hits_for("rl-site.com")
    assert hits.count("/a") == 1  # not hammered
    row = (await _rows(sf, "select status, retry_count, next_crawl_at > now() + interval '500 seconds' as long_wait from crawl_queue where url like '%/a'"))[0]
    assert row.status == "retry_wait" and row.retry_count == 1 and row.long_wait  # Retry-After (600s) beat our 1s back-off
    assert await scalar(sf, "select blocked_until > now() + interval '500 seconds' from domain_throttle where domain = 'rl-site.com'")
    assert await scalar(sf, "select page_state from crawl_attempts where http_status = 429") == "HTTP_429"


async def test_retries_exhaust_to_failed_after_retries(sf, web):
    st = cfg(CRAWLEE_MAX_RETRIES=1, CRAWLEE_RETRY_BACKOFF_SECONDS=0, CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_REQUEST_TIMEOUT=3)
    worker, bid = await setup(sf, web, [("dead-site.com", "/")], st)
    async with sf() as s, s.begin():  # nothing listens on port 1: connection refused
        await s.execute(text("UPDATE crawl_queue SET url = 'http://127.0.0.1:1/x', canonical_url = 'http://127.0.0.1:1/x'"))
    await drain(worker, rounds=4)
    assert await scalar(sf, "select status from crawl_queue") == "failed"
    assert await scalar(sf, "select count(*) from crawl_attempts") == 2
    assert await scalar(sf, "select page_state from crawl_attempts order by id desc limit 1") == "FAILED_AFTER_RETRIES"
    assert await scalar(sf, "select count(*) from crawl_attempts where page_state = 'NO_TARGET_LINK_FOUND'") == 0


# ---------- interruption / restart ----------
async def lease_jobs(sf, st, worker_id="w-int"):
    async with sf() as s, s.begin():
        rows = await queue.lease(s, worker_id, utcnow(), st)
        snap = [(r.id, r.business_id, r.url, r.depth, r.provider, r.retry_count, r.render_js, r.batch_id, r.lease_gen) for r in rows]
        ctx = await svc.load_job_context(s, {r[1] for r in snap})
    return [svc.Job(id=i, business_id=b, url=u, depth=d, provider=p, retry_count=rc, render_js=js, target_domain=ctx[b][0],
                    keywords=ctx[b][1], aliases=ctx[b][2], batch_id=bt, lease_gen=lg) for i, b, u, d, p, rc, js, bt, lg in snap]


async def test_shutdown_abort_is_interrupted_resumable_and_costs_no_retry(sf, web):
    web.page("int-site.com", "/p", html(LINK))
    worker, _ = await setup(sf, web, [("int-site.com", "/p")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    jobs = await lease_jobs(sf, worker.settings)
    assert jobs
    stop = asyncio.Event()
    r = runner_mod.BatchRunner(sf, worker.settings, "w-int", stop)
    r.key_of, r.by_key = {j.id: f"{j.id}-k" for j in jobs}, {f"{j.id}-k": j for j in jobs}
    stop.set()  # CTRL+C: Playwright now reports net::ERR_ABORTED for the in-flight navigation
    await r._on_failed(SimpleNamespace(request=SimpleNamespace(unique_key=f"{jobs[0].id}-k")), Exception("net::ERR_ABORTED at https://share.google/x"))
    assert r.stats["interrupted"] == 1 and r.stats["failed"] == 0
    row = (await _rows(sf, "select status, retry_count, lease_owner from crawl_queue"))[0]
    assert (row.status, row.retry_count, row.lease_owner) == ("pending", 0, None)
    assert await scalar(sf, "select page_state from crawl_attempts") == "INTERRUPTED"
    # restart: the same row is picked up and processed normally
    stats = await worker.crawl_once()
    assert stats["pages"] == 1 and await scalar(sf, "select count(*) from backlink_records") == 1


async def test_browser_launch_failure_is_deferred_not_a_retry_or_immediate_requeue(sf, web):
    web.page("bl-site.com", "/p", html(LINK))
    worker, _ = await setup(sf, web, [("bl-site.com", "/p")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    jobs = await lease_jobs(sf, worker.settings)
    r = runner_mod.BatchRunner(sf, worker.settings, "w-int", asyncio.Event())
    r.key_of, r.by_key = {j.id: f"{j.id}-k" for j in jobs}, {f"{j.id}-k": j for j in jobs}
    await r._on_failed(SimpleNamespace(request=SimpleNamespace(unique_key=f"{jobs[0].id}-k")),
                       Exception("BrowserType.launch: Running as root without --no-sandbox is not supported"))
    row = (await _rows(sf, "select status, retry_count, lease_owner, next_crawl_at > now() as later from crawl_queue"))[0]
    assert (row.status, row.retry_count, row.lease_owner, row.later) == ("pending", 0, None, True)
    assert not await worker.crawl_once()  # nothing leased on the next tick (None)


async def test_cancelled_batch_releases_leases_without_consuming_retries(sf, web):
    web.page("cx-site.com", "/", html(LINK))
    orig = web.server.RequestHandlerClass.do_GET

    def slow_get(self):
        import time
        time.sleep(4)
        orig(self)

    web.server.RequestHandlerClass.do_GET = slow_get
    worker, _ = await setup(sf, web, [("cx-site.com", "/")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_REQUEST_TIMEOUT=10))
    t = asyncio.create_task(worker.crawl_once())
    await asyncio.sleep(1.5)
    assert await scalar(sf, "select status from crawl_queue") == "leased"
    t.cancel()  # force exit (second CTRL+C)
    with pytest.raises(asyncio.CancelledError):
        await t
    row = (await _rows(sf, "select status, retry_count, lease_owner from crawl_queue"))[0]
    # Crawlee lets the in-flight request finish before unwinding; either way nothing stays leased and no retry is consumed
    assert row.status in ("pending", "completed") and row.retry_count == 0 and row.lease_owner is None


async def test_crashed_worker_lease_is_recovered_and_job_finishes(sf, web):
    web.page("crash-site.com", "/", html(LINK))
    worker, _ = await setup(sf, web, [("crash-site.com", "/")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await lease_jobs(sf, worker.settings, "dead-worker")
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET lease_expires_at = now() - interval '1 minute', next_crawl_at = now()"))
    stats = await worker.crawl_once()
    assert stats["pages"] == 1 and await scalar(sf, "select status from crawl_queue") == "completed"


# ---------- statistics ----------
async def test_batch_statistics_reconcile_with_stored_attempts(sf, web):
    web.page("s1-site.com", "/", html(LINK))
    web.page("s2-site.com", "/", html("<p>nothing</p>"))
    web.page("s3-site.com", "/", "no", status=403)
    web.page("s4-site.com", "/", "gone", status=404)
    web.page("s5-site.com", "/", "boom", status=500)
    hosts = [f"s{i}-site.com" for i in range(1, 6)]
    worker, _ = await setup(sf, web, [(h, "/") for h in hosts], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_RETRY_BACKOFF_SECONDS=3600))
    stats = await worker.crawl_once()
    assert stats["jobs"] == 5 and stats["pages"] == 2 and stats["failed"] == 3 and stats["blocked"] == 1
    assert stats["reconciled"] is True
    # the database is the source of truth and says the same
    assert await scalar(sf, "select count(*) from crawl_attempts where outcome = 'ok'") == stats["pages"]
    assert await scalar(sf, "select count(*) from crawl_attempts where outcome <> 'ok'") == stats["failed"]
    assert await scalar(sf, "select count(*) from crawl_attempts") == stats["jobs"]
    # Crawlee's own numbers are reported separately and cover the same single static run here
    assert stats["engine_static_total"] == 5 and "engine_js_total" not in stats
    assert await scalar(sf, "select count(*) from crawl_attempts where outcome <> 'ok' and page_state = 'NO_TARGET_LINK_FOUND'") == 0
    assert await scalar(sf, "select count(*) from crawl_attempts where page_state = 'NO_TARGET_LINK_FOUND'") == 1


# ---------- Playwright through the real worker ----------
JS_PAGE = ("<html><head><title>app</title></head><body><div id='root'></div><script>var a=1</script><script>var b=2</script>"
           "<script>document.getElementById('root').innerHTML='<article><p>' + 'rendered text '.repeat(40) + "
           "'</p><a href=\"https://codigix.co/\" rel=\"nofollow\">Codigix</a></article>'</script></body></html>")


async def test_playwright_renders_js_shell_through_worker_without_duplicates_or_leaks(sf, web):
    psutil = pytest.importorskip("psutil")
    st = cfg(CRAWLEE_PLAYWRIGHT_ENABLED=True, CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_REQUEST_TIMEOUT=30, CRAWLEE_HOST_MIN_INTERVAL=0.5)
    web.page("127.0.0.1", "/app", JS_PAGE)
    url = web.url("127.0.0.1", "/app")
    worker, bid = await setup(sf, web, [], st)
    async with sf() as s, s.begin():
        await queue.enqueue(s, bid, [QueueItem(url=url, canonical_url=url, domain="127.0.0.1", provider="keenable", priority=70, depth=0,
                                               source_ref="q:1", fingerprint="fp-js")], utcnow(), st)
    s1 = await worker.crawl_once()  # static: empty shell -> handed to the browser
    assert s1["requeued_js"] == 1 and s1["pages"] == 0 and s1["reconciled"], (s1, await _rows(sf, "select outcome, page_state, substr(error, 1, 900) from crawl_attempts"))
    assert await scalar(sf, "select render_js from crawl_queue") is True
    s2 = await worker.crawl_once()  # Playwright: same extractor, same matching, same persistence
    assert s2["pages"] == 1 and s2["backlinks"] == 1 and s2["new_backlinks"] == 1 and s2["reconciled"], (s2, await _rows(sf, "select outcome, page_state, substr(error, 1, 900) from crawl_attempts"))
    assert s2["engine_js_finished"] == 1
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    states = [r[0] for r in await _rows(sf, "select page_state || ':' || renderer from crawl_attempts order by id")]
    assert states == ["JS_RENDER_REQUIRED:HTTP", "TARGET_LINK_FOUND:PLAYWRIGHT"]
    # HTTPX and Playwright share one throttle row for the domain
    assert await scalar(sf, "select count(*) from domain_throttle where domain = '127.0.0.1'") == 1
    # re-render the same page: still exactly one backlink record (fingerprint uniqueness across HTTP + browser)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'pending', next_crawl_at = now()"))
    await worker.crawl_once()
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    await asyncio.sleep(1.0)
    assert not [c for c in psutil.Process().children(recursive=True) if any(n in c.name().lower() for n in ("chrome", "chromium", "headless_shell"))]


async def test_playwright_budget_exhausted_keeps_static_result_with_js_state(sf, web):
    st = cfg(CRAWLEE_PLAYWRIGHT_ENABLED=True, CRAWLEE_PLAYWRIGHT_MAX_PER_BUSINESS=0, CRAWLEE_RESPECT_ROBOTS_TXT=False)
    web.page("shell-site.com", "/", JS_PAGE)
    worker, _ = await setup(sf, web, [("shell-site.com", "/")], st)
    stats = await worker.crawl_once()
    assert stats["requeued_js"] == 0 and stats["pages"] == 1
    assert await scalar(sf, "select page_state from crawl_attempts") == "JS_RENDER_REQUIRED"
    assert "engine_js_total" not in stats  # no browser launched
