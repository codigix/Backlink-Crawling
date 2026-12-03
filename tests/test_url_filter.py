"""Centralised URL path exclusions: pure rules, config, and every admission path (enqueue, outlinks, persistent queue,
redirects, seeds) through the real HTTP and Playwright crawlers against the local fake web."""
import pytest
from sqlalchemy import text

from app.core.config import Settings
from app.crawler.redirects import resolve_redirects
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services.sync_service import utcnow
from app.utils.url_filter import (DEFAULT_EXCLUDED_PATHS, ExcludedPathConfigError, effective_excluded_paths, is_excluded_url,
                                  normalize_excluded_paths, parse_additional_paths)
from tests.conftest import FakeProvider, scalar
from tests.fakeweb import FakeWeb
from tests.test_crawler_e2e import _rows, cfg, drain, html, setup
from tests.test_reliability import JS_PAGE

D = DEFAULT_EXCLUDED_PATHS
T = "https://www.tumblr.com"


# ---------------- pure rules ----------------

def test_exactly_four_defaults():
    assert D == ("/tags", "/tagged", "/likes", "/comments")
    assert effective_excluded_paths() == D


@pytest.mark.parametrize("url", [
    f"{T}/tags", f"{T}/tags/technology", f"{T}/tagged/artificial-intelligence", f"{T}/tagged", f"{T}/codigixinfotech/likes",
    f"{T}/codigixinfotech/comments", "https://example.com/comments/123", "https://example.com/page/tags/seo", "https://example.com/tags/",
    "https://example.com/TAGS/Seo", "https://example.com//tags//x", "https://example.com/a/tagged/b/c", "https://example.com/%74ags/x",
    "https://example.com/tags?x=1#y", "https://example.com/likes/"])
def test_excluded(url):
    r = is_excluded_url(url, D)
    assert r and r.reason.startswith("URL_SKIPPED_PATH_RULE: /")


@pytest.mark.parametrize("url", [
    f"{T}/codigixinfotech", f"{T}/", "https://example.com", "https://example.com/notags", "https://example.com/tagstory",
    "https://example.com/blog/comments-policy", "https://example.com/articles/likes-and-dislikes", "https://example.com/links",
    "https://example.com/search", "https://example.com/archive", "https://example.com/post?next=/tags/seo",
    "https://example.com/post?ref=/comments", "https://example.com/post#/comments", "https://example.com/post#tags",
    "https://tags.example.com/post", "https://example.com/tag/seo", "https://example.com/like"])
def test_allowed(url):
    assert not is_excluded_url(url, D)


@pytest.mark.parametrize("url", ["", None, "http://[bad", "https://example.com:notaport/x"])
def test_malformed_is_rejected_safely(url):
    r = is_excluded_url(url, D)
    assert r and "malformed" in r.reason


def test_additional_paths_are_additive_and_normalised():
    extra = parse_additional_paths("/activity, /Dashboard/ ,/notifications,/tags,/activity")
    assert extra == ("/activity", "/dashboard", "/notifications", "/tags")
    eff = effective_excluded_paths(extra)
    assert eff == ("/tags", "/tagged", "/likes", "/comments", "/activity", "/dashboard", "/notifications")  # defaults stay, no duplicates
    assert is_excluded_url("https://x.com/me/Dashboard/home", eff) and is_excluded_url("https://x.com/tags", eff)
    assert not is_excluded_url("https://x.com/dashboard-tips", eff)


def test_multi_segment_rule():
    assert is_excluded_url("https://x.com/u/settings/privacy", ["/u/settings"])
    assert not is_excluded_url("https://x.com/settings/u", ["/u/settings"])


def test_empty_config_works():
    assert parse_additional_paths("") == () and parse_additional_paths(None) == () and parse_additional_paths(" , ,") == ()
    assert Settings(_env_file=None, CRAWLER_ADDITIONAL_EXCLUDED_PATHS="").excluded_paths == D


@pytest.mark.parametrize("bad", ["tags", "/", "//", "/a?b=1", "/a#b", "/tags/*", "https://x.com/tags", "/a b", "/../etc"])
def test_invalid_patterns_rejected_clearly(bad):
    with pytest.raises(ExcludedPathConfigError, match="invalid excluded path"):
        normalize_excluded_paths([bad])
    with pytest.raises(ValueError):
        Settings(_env_file=None, CRAWLER_ADDITIONAL_EXCLUDED_PATHS=bad)


def test_env_configuration(monkeypatch):
    monkeypatch.setenv("CRAWLER_ADDITIONAL_EXCLUDED_PATHS", "/activity,/dashboard")
    assert Settings(_env_file=None).excluded_paths == (*D, "/activity", "/dashboard")


# ---------------- admission ----------------

@pytest.fixture
async def web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    yield w
    w.stop()


def item(url, **kw):
    return svc.make_item(url, **{"provider": "keenable", "priority": 70, "depth": 0, "source_ref": "q:1", **kw})


async def test_enqueue_never_admits_excluded_urls(sf, web):
    st = cfg()
    _, bid = await setup(sf, web, [], st)
    items = [item(f"https://site-a.com{p}") for p in ("/tags", "/tags/seo", "/tagged/x", "/likes", "/comments", "/links", "/search", "/archive", "/notags")]
    async with sf() as s, s.begin():
        new_pages, new_rows = await queue.enqueue(s, bid, items, utcnow(), st)
    assert new_rows == 4 == new_pages
    assert {r[0] for r in await _rows(sf, "select substr(url, 19) from crawl_queue")} == {"/links", "/search", "/archive", "/notags"}
    assert await scalar(sf, "select count(*) from discovered_pages") == 4  # excluded URLs leave no page row either


async def test_budget_counts_only_admitted_urls(sf, web):
    st = cfg(CRAWLEE_MAX_PAGES_PER_BATCH=3)
    _, bid = await setup(sf, web, [], st)
    items = [item(f"https://site-a.com/tags/{i}") for i in range(10)] + [item(f"https://site-b.com/p{i}") for i in range(3)]
    async with sf() as s, s.begin():
        _, rows = await queue.enqueue(s, bid, items, utcnow(), st)
    assert rows == 3  # the ten excluded URLs used none of the 3-page budget


async def test_excluded_seed_is_reported_rejected(make_client, sf):
    c = make_client([FakeProvider()])
    r = (await c.post("/api/v1/backlinks/seed-urls", json={"target_domain": "codigix.co", "seed_urls": [
        "https://www.tumblr.com/tagged/seo", "https://www.tumblr.com/codigixinfotech", "https://www.tumblr.com/codigixinfotech/likes"]})).json()
    assert r["seeds_queued"] == 1
    assert [x["reason"] for x in r["seeds_rejected"]] == ["URL_SKIPPED_PATH_RULE: /tagged", "URL_SKIPPED_PATH_RULE: /likes"]
    assert await scalar(sf, "select url from crawl_queue") == "https://www.tumblr.com/codigixinfotech"


def test_outlinks_excluded_before_the_per_page_cap():
    from bs4 import BeautifulSoup

    from app.crawler.extractor import extract_page
    body = "".join(f'<a href="https://s.com/tags/{i}">seo</a>' for i in range(40)) + '<a href="https://s.com/links">seo</a>'
    st = Settings(_env_file=None, CRAWLEE_MAX_LINKS_PER_PAGE=5)
    ex = extract_page(BeautifulSoup(f"<html><body>{body}</body></html>", "lxml"), "https://src.com/p", frozenset({"codigix.co"}), utcnow())
    job = svc.Job(id=1, business_id=1, url="https://src.com/p", depth=0, provider="keenable", retry_count=0, render_js=False,
                  target_domain="codigix.co", keywords=["seo"], aliases=[], batch_id=None, others={})
    out = svc.select_outlinks(ex, job, st, "src.com", 1)
    assert [o.url for o in out] == ["https://s.com/links"]  # excluded links did not take one of the 5 slots


async def test_redirect_resolution_does_not_request_excluded_destination(web):
    web.page("short.test", "/go", "", status=302, headers={"Location": web.url("short.test", "/tags/x")})
    web.page("short.test", "/tags/x", "never")
    chain, final, outcome = await resolve_redirects(web.url("short.test", "/go"), cfg())
    assert final is None and outcome == "unresolved:excluded_path"
    assert "/tags/x" not in web.hits_for("short.test")


async def test_redirect_to_target_with_excluded_looking_path_still_resolves(web):
    web.page("short.test", "/go", "", status=302, headers={"Location": "https://codigix.co/comments/9"})
    chain, final, outcome = await resolve_redirects(web.url("short.test", "/go"), cfg(), stop_domains=frozenset({"codigix.co"}))
    assert (final, outcome) == ("https://codigix.co/comments/9", "resolved")


# ---------------- through the real crawlers ----------------

SITE = "site-a.com"
LINKS = ["/tags", "/tags/seo", "/tagged/example", "/likes", "/comments", "/links", "/search", "/archive", "/post/1"]


def fake_site(web):
    web.page(SITE, "/", html("".join(f'<a href="{web.url(SITE, p)}">seo {p}</a>' for p in LINKS)))
    for p in LINKS:
        web.page(SITE, p, html(f"<h1>{p}</h1>"))


async def test_http_crawl_excludes_only_the_four_categories(sf, web):
    fake_site(web)
    worker, bid = await setup(sf, web, [(SITE, "/")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await drain(worker)
    assert set(web.hits_for(SITE)) == {"/", "/links", "/search", "/archive", "/post/1"}
    assert await scalar(sf, "select count(*) from crawl_queue where url ~ '/(tags|tagged|likes|comments)'") == 0
    assert await scalar(sf, "select count(*) from crawl_attempts a join crawl_queue q on q.id = a.queue_id "
                            "where q.url ~ '/(tags|tagged|likes|comments)'") == 0
    assert await scalar(sf, "select count(*) from crawl_attempts where outcome = 'ok'") == 5


async def test_additional_path_from_config_excludes_without_code_change(sf, web):
    for p in ("/activity", "/links", "/tags"):
        web.page(SITE, p, html("x"))
    web.page(SITE, "/", html("".join(f'<a href="{web.url(SITE, p)}">seo {p}</a>' for p in ("/activity", "/links", "/tags"))))
    worker, _ = await setup(sf, web, [(SITE, "/")], cfg(CRAWLER_ADDITIONAL_EXCLUDED_PATHS="/activity", CRAWLEE_RESPECT_ROBOTS_TXT=False))
    await drain(worker)
    assert set(web.hits_for(SITE)) == {"/", "/links"}


async def test_persisted_queue_rows_are_checked_before_fetch(sf, web):
    web.page(SITE, "/activity", html("x"))
    web.page(SITE, "/links", html("x"))
    worker, bid = await setup(sf, web, [(SITE, "/activity"), (SITE, "/links")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))  # admitted under defaults
    worker.settings = cfg(CRAWLER_ADDITIONAL_EXCLUDED_PATHS="/activity", CRAWLEE_RESPECT_ROBOTS_TXT=False)  # rule added later
    stats = await worker.crawl_once()
    assert stats["skipped_path_rule"] == 1 and web.hits_for(SITE) == ["/links"]
    assert await scalar(sf, "select status from crawl_queue where url like '%/activity'") == "skipped"
    assert await scalar(sf, "select count(*) from crawl_attempts") == 1  # only the fetched page has an attempt


async def test_http_redirect_into_excluded_path_is_not_requested(sf, web):
    web.page(SITE, "/go", "", status=302, headers={"Location": "/tags/x"})
    web.page(SITE, "/tags/x", html("never"))
    worker, _ = await setup(sf, web, [(SITE, "/go")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    stats = await worker.crawl_once()
    assert "/tags/x" not in web.hits_for(SITE) and stats["skipped_path_rule"] == 1 and stats["pages"] == 0
    assert await scalar(sf, "select status from crawl_queue") == "skipped"
    assert "URL_SKIPPED_PATH_RULE: /tags" in await scalar(sf, "select last_error from crawl_queue")


async def test_valid_business_backlinks_with_excluded_looking_paths_are_kept(sf, web):
    web.page("blog-b.com", "/post", html('<a href="https://codigix.co/comments/9">one</a> <a href="https://codigix.co/tags/seo">two</a>'))
    worker, _ = await setup(sf, web, [("blog-b.com", "/post")], cfg(CRAWLEE_RESPECT_ROBOTS_TXT=False))
    stats = await worker.crawl_once()
    assert stats["backlinks"] == 2
    assert await scalar(sf, "select count(*) from backlink_records where destination_url like '%/comments/9' "
                            "or destination_url like '%/tags/seo'") == 2


async def test_playwright_does_not_navigate_to_excluded_redirect_target(sf, web):
    """Chromium resolves DNS itself, so the browser test runs on 127.0.0.1 (no discovery there: IP hosts are never queued).
    Discovery filtering is shared code (select_outlinks / enqueue) and covered above; this proves the browser-side redirect guard."""
    pytest.importorskip("playwright")
    from app.repositories.crawl_queue_repository import QueueItem
    st = cfg(CRAWLEE_PLAYWRIGHT_ENABLED=True, CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_REQUEST_TIMEOUT=30)
    h = "127.0.0.1"
    web.page(h, "/app", JS_PAGE)
    web.page(h, "/go", "", status=302, headers={"Location": "/tags/z"})
    web.page(h, "/tags/z", html("never"))
    worker, bid = await setup(sf, web, [], st)
    async with sf() as s, s.begin():
        await queue.enqueue(s, bid, [QueueItem(url=web.url(h, p), canonical_url=web.url(h, p), domain=h, provider="keenable", priority=70,
                                               depth=0, source_ref="q:1", fingerprint=f"fp{p}") for p in ("/app", "/go")], utcnow(), st)
        await s.execute(text("UPDATE crawl_queue SET render_js = true"))
    stats = await worker.crawl_once()
    assert "/tags/z" not in web.hits_for(h)
    assert stats["pages"] == 1 and stats["skipped_path_rule"] == 1, stats
    assert await scalar(sf, "select status from crawl_queue where url like '%/go'") == "skipped"
    assert "URL_SKIPPED_PATH_RULE: /tags" in await scalar(sf, "select last_error from crawl_queue where url like '%/go'")
