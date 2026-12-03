"""Shared PostgreSQL robots policy: parsing, origin keying, failure semantics (never fail open), HTTP + Playwright gate."""
import httpx
import pytest
from sqlalchemy import text

from app.crawler import runner as runner_mod
from app.crawler import throttle
from app.services.sync_service import utcnow
from tests.conftest import scalar, settings
from tests.fakeweb import FakeWeb
from tests.test_crawler_e2e import LINK, cfg, html, setup
from tests.test_reliability import JS_PAGE


@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


def st(**kw):
    return settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, **kw)


def robots(web, host, body, status=200, headers=None):
    web.page(host, "/robots.txt", body, status=status, headers={"Content-Type": "text/plain", **(headers or {})})


async def decide(sf, web, host, path, **kw):
    return await throttle.robots_decision(sf, st(**kw), web.url(host, path), utcnow())


async def test_asyncclient_accepts_timeout_headers_and_closes(web):
    web.page("c-site.com", "/", "hi")
    async with httpx.AsyncClient(timeout=5, headers={"User-Agent": "x"}, follow_redirects=False) as c:
        assert (await c.get(web.url("c-site.com"))).status_code == 200
    assert c.is_closed


def test_crawlee_builtin_robots_is_off_and_cause_was_impit_stub():
    from app.core.config import Settings
    assert runner_mod._common_kwargs(Settings(CRAWLEE_RESPECT_ROBOTS_TXT=True), 1)["respect_robots_txt_file"] is False


async def test_allow_disallow_useragent_and_cache(sf, web):
    robots(web, "r-site.com", "User-agent: *\nDisallow: /private\nAllow: /private/ok\n\nUser-agent: BacklinkFinderBot\nDisallow: /bot\n# junk\nnot a line\n")
    assert (await decide(sf, web, "r-site.com", "/open")).allowed is True
    assert (await decide(sf, web, "r-site.com", "/bot/x")).allowed is False  # our own UA group wins
    assert (await decide(sf, web, "r-site.com", "/private/x")).allowed is True  # specific group replaces '*'
    assert web.hits_for("r-site.com").count("/robots.txt") == 1  # fetched once, then served from PostgreSQL
    assert await scalar(sf, "select fetch_status from robots_policy_cache") == "ok"


async def test_star_group_disallow_and_empty_file(sf, web):
    robots(web, "s-site.com", "User-agent: *\nDisallow: /private\n")
    robots(web, "e-site.com", "")
    assert (await decide(sf, web, "s-site.com", "/private/a?x=1")).allowed is False
    assert (await decide(sf, web, "e-site.com", "/anything")).allowed is True


async def test_origins_are_independent(sf, web):
    robots(web, "o-site.com", "User-agent: *\nDisallow: /\n")
    robots(web, "www.o-site.com", "User-agent: *\nDisallow:\n")
    assert (await decide(sf, web, "o-site.com", "/p")).allowed is False
    assert (await decide(sf, web, "www.o-site.com", "/p")).allowed is True
    assert await scalar(sf, "select count(*) from robots_policy_cache") == 2


async def test_crawl_delay_extracted_and_expiry_refreshes(sf, web):
    robots(web, "d-site.com", "User-agent: *\nCrawl-delay: 4\n")
    d = await decide(sf, web, "d-site.com", "/p")
    assert d.allowed and d.delay == 4
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE robots_policy_cache SET expires_at = now() - interval '1 minute'"))
    robots(web, "d-site.com", "User-agent: *\nDisallow: /p\n")
    assert (await decide(sf, web, "d-site.com", "/p")).allowed is False  # refreshed after expiry


async def test_redirected_robots_and_private_redirect_rejected(sf, web):
    robots(web, "rd-site.com", "", status=301, headers={"Location": web.url("rd-target.com", "/robots.txt")})
    robots(web, "rd-target.com", "User-agent: *\nDisallow: /x\n")
    assert (await decide(sf, web, "rd-site.com", "/x")).allowed is False
    robots(web, "bad-site.com", "", status=302, headers={"Location": web.url("int-site.com", "/robots.txt")})
    robots(web, "int-site.com", "User-agent: *\nDisallow:\n")

    async def only_int_private(host):
        return host != "int-site.com"
    import app.crawler.throttle as t
    orig = t.host_resolves_public
    t.host_resolves_public = only_int_private
    try:
        d = await throttle.robots_decision(sf, settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=False), web.url("bad-site.com", "/p"), utcnow())
    finally:
        t.host_resolves_public = orig
    assert d.allowed is None  # private redirect destination refused: not treated as permission


@pytest.mark.parametrize("status,expected,cached", [(404, True, "unavailable"), (410, True, "unavailable"),
                                                     (401, False, "restricted"), (403, False, "restricted")])
async def test_robots_status_outcomes(sf, web, status, expected, cached):
    robots(web, "x-site.com", "nope", status=status)
    assert (await decide(sf, web, "x-site.com", "/p")).allowed is expected
    assert await scalar(sf, "select fetch_status from robots_policy_cache") == cached


async def test_429_blocks_domain_and_defers(sf, web):
    robots(web, "t-site.com", "slow", status=429, headers={"Retry-After": "300"})
    d = await decide(sf, web, "t-site.com", "/p")
    assert d.allowed is None
    assert await scalar(sf, "select blocked_until > now() + interval '200 seconds' from domain_throttle where domain = 't-site.com'")
    assert await scalar(sf, "select fetch_status from robots_policy_cache") == "rate_limited"


async def test_500_and_network_failure_never_fail_open_and_outage_keeps_cached_policy(sf, web):
    robots(web, "f-site.com", "boom", status=500)
    d = await decide(sf, web, "f-site.com", "/p")
    assert d.allowed is None and await scalar(sf, "select fetch_status from robots_policy_cache") == "unreachable"
    d = await throttle.robots_decision(sf, st(), "http://127.0.0.1:1/p", utcnow())  # connection refused
    assert d.allowed is None
    # valid cached policy survives a temporary outage
    robots(web, "k-site.com", "User-agent: *\nDisallow: /no\n")
    assert (await decide(sf, web, "k-site.com", "/no")).allowed is False
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE robots_policy_cache SET expires_at = now() - interval '1 minute' WHERE origin like '%k-site.com%'"))
    robots(web, "k-site.com", "down", status=503)
    assert (await decide(sf, web, "k-site.com", "/no")).allowed is False
    assert await scalar(sf, "select fetch_status from robots_policy_cache where origin like '%k-site.com%'") == "ok"


async def test_http_gate_never_fetches_disallowed_and_unreachable_robots_defers(sf, web):
    robots(web, "g-site.com", "User-agent: *\nDisallow: /private\n")
    web.page("g-site.com", "/private/a", html(LINK))
    web.page("g-site.com", "/open", html(LINK))
    robots(web, "h-site.com", "x", status=500)
    web.page("h-site.com", "/p", html(LINK))
    worker, _ = await setup(sf, web, [("g-site.com", "/private/a"), ("g-site.com", "/open"), ("h-site.com", "/p")], cfg())
    stats = await worker.crawl_once()
    assert "/private/a" not in web.hits_for("g-site.com") and "/open" in web.hits_for("g-site.com")
    assert web.hits_for("h-site.com") == ["/robots.txt"]  # robots unreachable: page not fetched
    assert (stats["blocked"], stats["deferred"], stats["pages"], stats["reconciled"]) == (1, 1, 1, True)
    assert await scalar(sf, "select count(*) from crawl_attempts where page_state = 'ROBOTS_DISALLOWED'") == 1


async def test_playwright_never_navigates_to_disallowed_url(sf, web):
    robots(web, "127.0.0.1", "User-agent: *\nDisallow: /app\nCrawl-delay: 1\n")
    web.page("127.0.0.1", "/app", JS_PAGE)
    from app.repositories import crawl_queue_repository as queue
    from app.repositories.crawl_queue_repository import QueueItem
    s_ = cfg(CRAWLEE_PLAYWRIGHT_ENABLED=True)
    worker, bid = await setup(sf, web, [], s_)
    url = web.url("127.0.0.1", "/app")
    async with sf() as s, s.begin():
        await queue.enqueue(s, bid, [QueueItem(url=url, canonical_url=url, domain="127.0.0.1", provider="keenable", priority=70, depth=0,
                                               source_ref="q:1", fingerprint="fp-r")], utcnow(), s_)
        await s.execute(text("UPDATE crawl_queue SET render_js = true"))  # straight to the browser path
    stats = await worker.crawl_once()
    assert web.hits_for("127.0.0.1") == ["/robots.txt"]  # the browser never requested /app
    assert stats["blocked"] == 1 and stats["engine_js_total"] == 1
    assert await scalar(sf, "select page_state from crawl_attempts") == "ROBOTS_DISALLOWED"
    assert await scalar(sf, "select count(*) from backlink_records") == 0
