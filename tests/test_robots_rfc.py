"""RFC 9309 matching, and the redirect resolver going through the shared robots/SSRF/throttle gate hop by hop."""
import functools

import httpx
import pytest
from sqlalchemy import text

from app.crawler import throttle
from app.crawler.redirects import resolve_redirects
from app.crawler.robots_rules import Rules
from app.repositories import crawl_queue_repository as queue
from app.repositories.crawl_queue_repository import QueueItem
from app.services.sync_service import utcnow
from tests.conftest import scalar, settings
from tests.fakeweb import FakeWeb
from tests.test_crawler_e2e import LINK, cfg, html, setup
from tests.test_reliability import JS_PAGE

T = "BacklinkFinderBot"


def ok(txt, path):
    return Rules(txt, T).allowed("https://x.com" + path)


def test_longest_match_and_equal_specificity_allow_wins():
    assert ok("User-agent: *\nAllow: /\nDisallow: /private\n", "/private/a") is False  # specific Disallow beats broad Allow
    assert ok("User-agent: *\nDisallow: /\nAllow: /public\n", "/public/a") is True  # specific Allow beats broad Disallow
    assert ok("User-agent: *\nDisallow: /page\nAllow: /page\n", "/page") is True  # tie -> Allow
    assert ok("User-agent: *\nDisallow: /a\n", "/b") is True  # no match -> allowed


def test_groups_combined_and_wildcard_group_only_as_fallback():
    txt = "User-agent: backlinkfinderbot\nDisallow: /a\n\nUser-agent: BacklinkFinderBot\nDisallow: /b\n\nUser-agent: *\nDisallow: /c\n"
    assert ok(txt, "/a") is False and ok(txt, "/b") is False  # both product-token groups apply
    assert ok(txt, "/c") is True  # '*' ignored because a specific group matched
    assert ok("User-agent: *\nDisallow: /c\n", "/c") is False  # fallback when nothing specific
    assert Rules("User-agent: other\nDisallow: /\n", T).allowed("https://x.com/p") is True


def test_wildcards_end_anchor_case_and_encoding():
    assert ok("User-agent: *\nDisallow: /*.pdf$\n", "/a/b.pdf") is False
    assert ok("User-agent: *\nDisallow: /*.pdf$\n", "/a/b.pdf?x=1") is True  # $ anchors the end (query counts)
    assert ok("User-agent: *\nDisallow: /fish*/x\n", "/fishing/x") is False
    assert ok("User-agent: *\nDisallow: /Private\n", "/private") is True  # paths are case-sensitive
    assert ok("User-agent: *\nDisallow: /Private\n", "/Private") is False
    assert ok("User-agent: *\nDisallow: /a%2Fb\n", "/a/b") is True  # encoded reserved char is not the literal one
    assert ok("User-agent: *\nDisallow: /a%2Fb\n", "/a%2fb") is False
    assert ok("User-agent: *\nDisallow: /%7Euser\n", "/~user") is False  # unreserved %7E == ~
    assert ok("User-agent: *\nDisallow: /\n", "/robots.txt") is True  # robots.txt itself is implicitly allowed
    assert ok("User-agent: *\ngarbage\nDisallow /x\nDisallow: /y\n", "/y") is False  # malformed lines ignored


def test_crawl_delay_from_matching_groups():
    assert Rules("User-agent: *\nCrawl-delay: 3\n", T).crawl_delay == 3
    assert Rules("User-agent: *\nCrawl-delay: 3\n\nUser-agent: BacklinkFinderBot\nCrawl-delay: 9\n", T).crawl_delay == 9


# ---------- redirect resolver through the gate ----------
@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


def robots(web, host, body, status=200):
    web.page(host, "/robots.txt", body, status=status, headers={"Content-Type": "text/plain"})


def redirect(web, host, path, to):
    web.page(host, path, "", status=302, headers={"Location": to})


async def resolve(sf, web, url, **kw):
    st = settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=kw.pop("private", True), **kw)
    async with httpx.AsyncClient(timeout=5) as c:
        return await resolve_redirects(url, st, c, frozenset(), functools.partial(throttle.page_gate, sf, st))


async def test_disallowed_shortener_gets_zero_requests(sf, web):
    robots(web, "short-site.com", "User-agent: *\nDisallow: /go\n")
    redirect(web, "short-site.com", "/go/1", web.url("dest-site.com", "/p"))
    chain, final, outcome = await resolve(sf, web, web.url("short-site.com", "/go/1"))
    assert outcome == "unresolved:robots_disallowed" and "/go/1" not in web.hits_for("short-site.com")
    assert web.hits_for("dest-site.com") == []


async def test_disallowed_destination_gets_zero_requests_and_each_origin_checked(sf, web):
    robots(web, "short-site.com", "User-agent: *\nDisallow:\n")
    robots(web, "mid-site.com", "User-agent: *\nDisallow:\n")
    robots(web, "dest-site.com", "User-agent: *\nDisallow: /p\n")
    redirect(web, "short-site.com", "/a", web.url("mid-site.com", "/b"))
    redirect(web, "mid-site.com", "/b", web.url("dest-site.com", "/p"))
    web.page("dest-site.com", "/p", html(LINK))
    chain, final, outcome = await resolve(sf, web, web.url("short-site.com", "/a"))
    assert outcome == "unresolved:robots_disallowed" and final is None
    assert "/p" not in web.hits_for("dest-site.com")
    assert "/robots.txt" in web.hits_for("dest-site.com")  # the destination's OWN policy was fetched and applied
    assert await scalar(sf, "select count(*) from robots_policy_cache") == 3  # one per origin


async def test_failed_robots_fetch_never_lets_a_hop_through(sf, web):
    robots(web, "short-site.com", "User-agent: *\nDisallow:\n")
    robots(web, "dest-site.com", "boom", status=500)
    redirect(web, "short-site.com", "/a", web.url("dest-site.com", "/p"))
    web.page("dest-site.com", "/p", "x")
    _, final, outcome = await resolve(sf, web, web.url("short-site.com", "/a"))
    assert outcome == "unresolved:robots_unknown" and "/p" not in web.hits_for("dest-site.com")


async def test_private_redirect_rejected_before_request_and_loops_and_hops_still_enforced(sf, web, monkeypatch):
    robots(web, "short-site.com", "User-agent: *\nDisallow:\n")
    redirect(web, "short-site.com", "/a", "http://127.0.0.1:9/secret")
    _, _, outcome = await resolve(sf, web, web.url("short-site.com", "/a"), private=False)
    assert outcome in ("unresolved:blocked_host", "unresolved:robots_unknown") and web.hits_for("127.0.0.1") == []
    redirect(web, "short-site.com", "/l1", web.url("short-site.com", "/l2"))
    redirect(web, "short-site.com", "/l2", web.url("short-site.com", "/l1"))
    assert (await resolve(sf, web, web.url("short-site.com", "/l1")))[2] == "unresolved:loop"
    for i in range(6):
        redirect(web, "short-site.com", f"/h{i}", web.url("short-site.com", f"/h{i + 1}"))
    assert (await resolve(sf, web, web.url("short-site.com", "/h0"), CRAWLEE_MAX_REDIRECT_HOPS=3))[2] == "unresolved:too_many_hops"


async def test_crawl_delay_applies_across_redirect_hops(sf, web):
    robots(web, "short-site.com", "User-agent: *\nCrawl-delay: 30\n")
    redirect(web, "short-site.com", "/a", web.url("short-site.com", "/b"))
    web.page("short-site.com", "/b", "end")
    _, _, outcome = await resolve(sf, web, web.url("short-site.com", "/a"))
    assert outcome == "unresolved:deferred"  # second hop would have to wait 30s on the same domain: not hammered
    assert web.hits_for("short-site.com").count("/a") == 1 and "/b" not in web.hits_for("short-site.com")


# ---------- HTTP and Playwright follow the same decisions ----------
async def test_http_and_playwright_same_policy_zero_requests_to_denied(sf, web):
    robots(web, "127.0.0.1", "User-agent: *\nDisallow: /denied\n")
    web.page("127.0.0.1", "/allowed", JS_PAGE)
    web.page("127.0.0.1", "/denied", JS_PAGE)
    s_ = cfg(CRAWLEE_PLAYWRIGHT_ENABLED=True)
    worker, bid = await setup(sf, web, [], s_)
    async with sf() as s, s.begin():
        for p, fp in (("/allowed", "a"), ("/denied", "d")):
            u = web.url("127.0.0.1", p)
            await queue.enqueue(s, bid, [QueueItem(url=u, canonical_url=u, domain="127.0.0.1", provider="keenable", priority=70, depth=0,
                                                   source_ref="q:1", fingerprint="fp-" + fp)], utcnow(), s_)
        await s.execute(text("UPDATE crawl_queue SET render_js = true"))  # both through the real browser
    stats = await worker.crawl_once()
    hits = web.hits_for("127.0.0.1")
    assert "/allowed" in hits and "/denied" not in hits  # browser: allowed page requested, denied page ZERO requests
    assert stats["pages"] == 1 and stats["blocked"] == 1
    assert await scalar(sf, "select count(*) from crawl_attempts where page_state = 'ROBOTS_DISALLOWED'") == 1
    # the HTTP crawler applies the identical decision (same gate, same cache row)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET render_js = false, status = 'pending', next_crawl_at = now() WHERE url like '%/denied'"))
    web.hits.clear()
    await worker.crawl_once()
    assert "/denied" not in web.hits_for("127.0.0.1")
