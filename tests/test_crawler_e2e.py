"""Real Crawlee runs against a local fake web (no internet, no credits)."""
import asyncio

import pytest

from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import onboarding_service
from app.workers.crawlee_worker import Worker
from tests.conftest import FakeProvider, scalar, settings
from tests.fakeweb import FakeWeb

LINK = '<a href="https://codigix.co/" rel="nofollow">Codigix</a>'


@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


def cfg(**kw):
    base = dict(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_MAX_REQUESTS_PER_MINUTE=6000, CRAWLEE_REQUEST_TIMEOUT=5,
                CRAWLEE_PER_DOMAIN_BATCH=5, CRAWLEE_MAX_LEASED_PER_BUSINESS=50, CRAWLEE_RESPECT_ROBOTS_TXT=True)
    base.update(kw)
    return settings(**base)


async def setup(sf, web, seeds, st):
    await onboarding_service.onboard(sf, st, [FakeProvider(script=[[]])], "https://codigix.co")
    bid = await scalar(sf, "select id from businesses")
    async with sf() as s, s.begin():
        await s.execute(__import__("sqlalchemy").text("UPDATE businesses SET business_name = 'Codigix SEO'"))  # relevance keywords
        await queue.enqueue(s, bid, [svc.make_item(web.url(h, p), provider="keenable", priority=70, depth=0, source_ref="q:1") for h, p in seeds],
                            __import__("datetime").datetime.now(__import__("datetime").UTC), st)
    return Worker(st, sf), bid


async def drain(worker, rounds=12):
    for _ in range(rounds):
        if not await worker.crawl_once():
            return


def html(body, head=""):
    return f"<html><head><title>t</title>{head}</head><body><article><p>{'text ' * 80}</p>{body}</article></body></html>"


async def test_forward_crawl_cross_domain_depth_and_backlinks(sf, web):
    st = cfg(CRAWLEE_MAX_CRAWL_DEPTH=2)
    # alpha(0) -> beta(1) -> gamma(2) -> delta(3: must NOT be crawled); beta also links to codigix (the backlink)
    web.page("alpha-site.com", "/", html(f'<a href="{web.url("beta-site.com", "/post")}">seo resources</a>'))
    web.page("beta-site.com", "/post", html(f'{LINK} <a href="{web.url("gamma-site.com", "/seo")}">seo more</a>',
                                            head='<meta property="article:published_time" content="2024-05-06">'))
    web.page("gamma-site.com", "/seo", html(f'<a href="{web.url("delta-site.com", "/seo")}">seo deeper</a>'))
    web.page("delta-site.com", "/seo", html(LINK))
    worker, bid = await setup(sf, web, [("alpha-site.com", "/")], st)
    await drain(worker)
    assert web.hits_for("delta-site.com") == []  # depth 3 > CRAWLEE_MAX_CRAWL_DEPTH=2: never fetched
    assert "/seo" in web.hits_for("gamma-site.com")  # depth 2: fetched, but its links are not expanded
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    assert await scalar(sf, "select concat_ws('|', source_domain, is_nofollow::text, placement, status, extract(year from published_at)::int) from backlink_records") \
        == "beta-site.com|true|CONTENT|active|2024"
    assert await scalar(sf, "select count(*) from referring_domains where referring_domain = 'beta-site.com'") == 1
    assert await scalar(sf, "select backlink_count from businesses") == 1
    assert await scalar(sf, "select count(*) from crawl_queue where status = 'completed'") == 3
    assert await scalar(sf, "select count(*) from crawl_attempts where outcome = 'ok'") == 3
    assert await scalar(sf, "select count(*) from sync_history where provider = 'crawlee'") == 1


async def test_continues_until_queue_is_empty_beyond_one_batch(sf, web):
    st = cfg(CRAWLEE_BATCH_SIZE=5, CRAWLEE_MAX_CRAWL_DEPTH=1, CRAWLEE_MAX_LINKS_PER_PAGE=50)
    hosts = [f"site{i}-site.com" for i in range(12)]
    for h in hosts:
        web.page(h, "/", html(LINK))
    worker, bid = await setup(sf, web, [(h, "/") for h in hosts], st)
    await drain(worker, rounds=10)
    assert await scalar(sf, "select count(*) from crawl_queue where status = 'completed'") == 12  # > one batch of 5
    assert await scalar(sf, "select count(*) from backlink_records") == 12
    assert await scalar(sf, "select count(*) from referring_domains") == 12


async def test_robots_txt_is_respected(sf, web):
    web.page("blocked-site.com", "/robots.txt", "User-agent: *\nDisallow: /private\n", headers={"Content-Type": "text/plain"})
    web.page("blocked-site.com", "/private/page", html(LINK))
    web.page("blocked-site.com", "/open", html(LINK))
    worker, _ = await setup(sf, web, [("blocked-site.com", "/private/page"), ("blocked-site.com", "/open")], cfg())
    await drain(worker)
    assert "/private/page" not in web.hits_for("blocked-site.com")
    assert await scalar(sf, "select status from crawl_queue where url like '%/private/page'") == "blocked"
    assert await scalar(sf, "select status from crawl_queue where url like '%/open'") == "completed"
    assert await scalar(sf, "select count(*) from backlink_records") == 1


async def test_http_failures_are_classified_and_transient_ones_retry(sf, web):
    web.page("e-site.com", "/gone", "nope", status=404)
    web.page("e-site.com", "/forbidden", "nope", status=403)
    web.page("e-site.com", "/boom", "nope", status=500)
    web.page("e-site.com", "/pdf", "%PDF", headers={"Content-Type": "application/pdf"})
    worker, _ = await setup(sf, web, [("e-site.com", p) for p in ("/gone", "/forbidden", "/boom", "/pdf")], cfg(CRAWLEE_RETRY_BACKOFF_SECONDS=3600))
    await drain(worker)
    rows = dict((await _rows(sf, "select url, status from crawl_queue")))
    st = {u.rsplit("/", 1)[1]: s for u, s in rows.items()}
    assert st == {"gone": "skipped", "forbidden": "blocked", "boom": "retry_wait", "pdf": "skipped"}
    assert await scalar(sf, "select retry_count from crawl_queue where url like '%/boom'") == 1
    assert await scalar(sf, "select next_crawl_at > now() + interval '30 minutes' from crawl_queue where url like '%/boom'")  # backoff
    assert await scalar(sf, "select count(*) from crawl_attempts") == 4  # every attempt recorded in history


async def test_ssrf_private_targets_and_redirects_are_blocked(sf, web):
    web.page("evil-site.com", "/", html("x"))
    web.page("evil-site.com", "/redir", "", status=302, headers={"Location": "http://internal-site.com/secret"})
    web.page("internal-site.com", "/secret", html(LINK))
    st = cfg(CRAWLEE_ALLOW_PRIVATE_HOSTS=False)  # production behaviour: fake hosts resolve to 127.0.0.1 -> private
    worker, _ = await setup(sf, web, [("evil-site.com", "/"), ("evil-site.com", "/redir")], st)
    await drain(worker)
    assert web.hits == []  # nothing, not even the first hop, reached the (loopback) server
    assert await scalar(sf, "select count(*) from crawl_queue where status = 'blocked'") == 2
    assert await scalar(sf, "select count(*) from backlink_records") == 0


async def test_unsafe_redirect_destination_is_blocked_when_only_the_second_hop_is_private(sf, web, monkeypatch):
    web.page("safe-site.com", "/go", "", status=302, headers={"Location": "http://internal-site.com/secret"})
    web.page("internal-site.com", "/secret", html(LINK))
    from app.crawler import runner

    async def only_internal_is_private(host):  # safe-site.com public, internal-site.com private
        return host != "internal-site.com"

    monkeypatch.setattr(runner, "host_resolves_public", only_internal_is_private)
    worker, _ = await setup(sf, web, [("safe-site.com", "/go")], cfg(CRAWLEE_ALLOW_PRIVATE_HOSTS=False, CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await drain(worker)
    assert "/secret" not in web.hits_for("internal-site.com")
    assert await scalar(sf, "select status from crawl_queue") == "blocked"
    assert await scalar(sf, "select count(*) from backlink_records") == 0


async def test_redirect_to_public_page_is_followed_and_final_url_is_the_source(sf, web):
    web.page("old-site.com", "/p", "", status=301, headers={"Location": web.url("new-site.com", "/p")})
    web.page("new-site.com", "/p", html(LINK))
    worker, _ = await setup(sf, web, [("old-site.com", "/p")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await drain(worker)
    assert await scalar(sf, "select source_domain from backlink_records") == "new-site.com"
    assert await scalar(sf, "select source_url like '%new-site.com%/p' from backlink_records")


async def test_missing_target_backlink_and_lost_link_verification(sf, web):
    web.page("v-site.com", "/a", html(LINK))
    worker, bid = await setup(sf, web, [("v-site.com", "/a")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_RECRAWL_DAYS=0))
    await drain(worker)
    assert await scalar(sf, "select status from backlink_records") == "active"
    web.page("v-site.com", "/a", html("<p>link removed</p>"))
    async with sf() as s, s.begin():
        await s.execute(__import__("sqlalchemy").text("UPDATE crawl_queue SET next_crawl_at = now() - interval '1 day'"))
    await drain(worker)  # due re-crawl: same queue row goes pending again, page loads fine, link is gone
    assert await scalar(sf, "select count(*) from crawl_queue") == 1
    assert await scalar(sf, "select status from backlink_records") == "active"  # one clean miss: pending confirmation, not lost
    async with sf() as s, s.begin():  # the confirming check, an independent observation (previous miss > 24 h old)
        await s.execute(__import__("sqlalchemy").text("UPDATE backlink_records SET last_missed_at = last_missed_at - interval '2 days'"))
        await s.execute(__import__("sqlalchemy").text("UPDATE crawl_queue SET next_crawl_at = now() - interval '1 minute'"))
    await drain(worker)
    assert await scalar(sf, "select status from backlink_records") == "lost"
    assert await scalar(sf, "select count(*) from backlink_records") == 1  # history kept, nothing deleted


async def test_two_workers_share_the_queue_without_double_processing(sf, web):
    hosts = [f"w{i}-site.com" for i in range(10)]
    for h in hosts:
        web.page(h, "/", html(LINK))
    st = cfg(CRAWLEE_BATCH_SIZE=4, CRAWLEE_MAX_CRAWL_DEPTH=0, CRAWLEE_RESPECT_ROBOTS_TXT=False)
    w1, bid = await setup(sf, web, [(h, "/") for h in hosts], st)
    w2 = Worker(st, sf)
    await asyncio.gather(*(w.crawl_once() for w in (w1, w2) for _ in range(1)))
    await asyncio.gather(*(w.crawl_once() for w in (w1, w2)))
    await asyncio.gather(*(w.crawl_once() for w in (w1, w2)))
    for h in hosts:
        assert web.hits_for(h).count("/") == 1, h  # each page fetched exactly once
    assert await scalar(sf, "select count(*) from backlink_records") == 10


async def test_slow_page_times_out_and_is_retried_later(sf, web):
    class Slow(FakeWeb):
        pass
    web.page("slow-site.com", "/", html(LINK))
    orig = web.server.RequestHandlerClass.do_GET

    def slow_get(self):
        import time
        if (self.headers.get("Host") or "").startswith("slow-site.com"):
            time.sleep(3)
        orig(self)

    web.server.RequestHandlerClass.do_GET = slow_get
    worker, _ = await setup(sf, web, [("slow-site.com", "/")], cfg(CRAWLEE_REQUEST_TIMEOUT=1, CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await drain(worker, rounds=1)
    assert await scalar(sf, "select status from crawl_queue") == "retry_wait"
    assert await scalar(sf, "select outcome from crawl_attempts") in ("timeout", "error")


async def _rows(sf, sql):
    from sqlalchemy import text
    async with sf() as s:
        return (await s.execute(text(sql))).all()


def test_crawler_construction_matches_installed_crawlee():
    """Regression: PlaywrightCrawler(pre_navigation_hooks=...) raised TypeError in BasicCrawler.__init__ on every batch."""
    from app.core.config import Settings
    from app.crawler.runner import check_crawler_config
    cfg = check_crawler_config(Settings(CRAWLEE_PLAYWRIGHT_ENABLED=True))
    assert cfg["playwright"] and cfg["crawlee"]


PLAIN = '<a href="https://codigix.co/">Codigix</a>'


async def test_x_robots_tag_nofollow_header_reaches_extractor(sf, web):
    a = "alpha-site.com"
    st = cfg(CRAWLEE_MAX_CRAWL_DEPTH=2)
    web.page(a, "/", html(f'{PLAIN} <a href="{web.url("beta-site.com", "/seo")}">seo more</a>'),
             headers={"X-Robots-Tag": "googlebot: nofollow"})
    web.page("beta-site.com", "/seo", html(LINK))
    worker, bid = await setup(sf, web, [(a, "/")], st)
    await drain(worker)
    assert "/" in web.hits_for(a)
    assert await scalar(sf, "select concat_ws('|', is_nofollow::text, coalesce(is_dofollow::text,'null')) from backlink_records") == "true|false"
    assert web.hits_for("beta-site.com") == []  # page-level nofollow: outlinks not followed


async def test_x_robots_tag_noindex_alone_keeps_dofollow(sf, web):
    st = cfg(CRAWLEE_MAX_CRAWL_DEPTH=2)
    web.page("alpha-site.com", "/", html(PLAIN), headers={"X-Robots-Tag": "noindex"})
    worker, bid = await setup(sf, web, [("alpha-site.com", "/")], st)
    await drain(worker)
    assert await scalar(sf, "select is_nofollow::text from backlink_records") == "false"


def js_page(web, host, headers, extra=""):
    """Static shell (noscript notice -> needs_js) whose links only exist after a script runs."""
    shell = ("<html><head><title>t</title></head><body><noscript>Please enable JavaScript</noscript><div id=app></div>"
             "<script>document.getElementById('app').innerHTML = " + repr(
                 "<article><p>" + "text " * 80 + "</p>" + PLAIN + extra + "</article>") + ";</script></body></html>")
    web.page(host, "/", shell, headers=headers)


@pytest.fixture
def chromium_maps_fake_hosts(monkeypatch, web):
    """Test-only: Chromium has its own resolver, so map the fixture hostnames to 127.0.0.1 via a launch flag.
    Production SSRF checks are untouched (they still run against the patched getaddrinfo in the worker process)."""
    from crawlee.crawlers import PlaywrightCrawler
    orig = PlaywrightCrawler.__init__
    rules = "MAP alpha-site.com 127.0.0.1, MAP beta-site.com 127.0.0.1"

    def init(self, *a, **kw):
        kw["browser_launch_options"] = {"args": [f"--host-resolver-rules={rules}"]}
        orig(self, *a, **kw)
    monkeypatch.setattr(PlaywrightCrawler, "__init__", init)


async def test_playwright_x_robots_tag_nofollow(sf, web, chromium_maps_fake_hosts):
    st = cfg(CRAWLEE_MAX_CRAWL_DEPTH=2, CRAWLEE_PLAYWRIGHT_ENABLED=True, CRAWLEE_REQUEST_TIMEOUT=30)
    js_page(web, "alpha-site.com", {"X-Robots-Tag": "googlebot: nofollow"},
            f'<a href="{web.url("beta-site.com", "/seo")}">seo more</a>')
    web.page("beta-site.com", "/seo", html(LINK))
    worker, bid = await setup(sf, web, [("alpha-site.com", "/")], st)
    await drain(worker)
    assert await scalar(sf, "select count(*) from crawl_queue where render_js") == 1  # the Playwright fallback really ran
    assert await scalar(sf, "select concat_ws('|', is_nofollow::text, coalesce(is_dofollow::text,'null')) from backlink_records") == "true|false"
    assert web.hits_for("beta-site.com") == []


async def test_playwright_x_robots_tag_noindex_alone_keeps_dofollow(sf, web, chromium_maps_fake_hosts):
    st = cfg(CRAWLEE_MAX_CRAWL_DEPTH=2, CRAWLEE_PLAYWRIGHT_ENABLED=True, CRAWLEE_REQUEST_TIMEOUT=30)
    js_page(web, "alpha-site.com", {"X-Robots-Tag": "noindex"})
    worker, bid = await setup(sf, web, [("alpha-site.com", "/")], st)
    await drain(worker)
    assert await scalar(sf, "select count(*) from crawl_queue where render_js") == 1
    assert await scalar(sf, "select is_nofollow::text from backlink_records") == "false"
