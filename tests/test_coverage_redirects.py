"""Redirect backlinks, broader extraction, per-page audit states, search-result accounting, worker config failures."""
from datetime import UTC, datetime

import httpx
import pytest
from bs4 import BeautifulSoup
from sqlalchemy import text

from app.crawler.extractor import extract_page
from app.crawler.redirects import resolve_redirects
from app.services import pipeline_service
from app.services.crawl_service import page_state, url_rejection
from app.workers.crawlee_worker import Worker
from tests.conftest import FakeProvider, scalar, settings
from tests.test_continuous_loop import Keenable, cfg, page, web  # noqa: F401  (web is a fixture)
from tests.test_discovery import FakeLLM, good

NOW = datetime(2026, 12, 2, tzinfo=UTC)


def ex(html, target="codigix.co", src="https://blog.example.org/p/1"):
    return extract_page(BeautifulSoup(html, "lxml"), src, target, NOW, use_htmldate=False)


# ---------- extraction ----------
def test_area_links_and_all_sections_are_inspected():
    r = ex('<header><a href="https://codigix.co/">h</a></header><map><area href="https://codigix.co/map" alt="Map"></map>'
           '<footer><a href="https://codigix.co/a">f</a></footer><aside><a href="https://codigix.co/s">s</a></aside>')
    assert sorted((b.tag, b.placement) for b in r.backlinks) == [("a", "FOOTER"), ("a", "HEADER"), ("a", "SIDEBAR"), ("area", "UNKNOWN")]
    assert r.anchors_total == 4


def test_url_forms_and_lookalikes():
    html = ('<base href="https://cdn.example.org/x/"><a href="//codigix.co/proto">p</a><a href="https://www.CODIGIX.co/a%20b">enc</a>'
            '<a href="https://notcodigix.co.example.com/">fake</a><a href="https://codigix.com/">other tld</a><p>visit codigix.co today</p>')
    r = ex(html)
    assert sorted(b.target_url for b in r.backlinks) == ["https://codigix.co/proto", "https://www.CODIGIX.co/a%20b"]  # text mention is not a link


def test_verified_aliases_count_but_lookalikes_do_not():
    html = '<a href="https://codigixinfotech.com/x">alias</a><a href="https://codigix.co/">main</a><a href="https://codigix.com/">no</a>'
    assert len(ex(html).backlinks) == 1
    assert len(ex(html, {"codigix.co", "codigixinfotech.com"}).backlinks) == 2


def test_same_destination_different_anchors_stay_distinct():
    r = ex('<p><a href="https://codigix.co/">one</a></p><footer><a href="https://codigix.co/">two</a></footer>')
    assert len(r.backlinks) == 2 and all(b.siblings == 2 for b in r.backlinks)


def test_shorteners_and_wrappers_become_candidates_not_backlinks():
    r = ex('<a href="https://bit.ly/abc">go</a><a href="https://pub.example.net/out?u=https%3A%2F%2Fcodigix.co%2Fx">w</a>'
           '<a href="https://plain.example.net/">p</a>')
    assert r.backlinks == [] and len(r.redirect_candidates) == 2 and [o.url for o in r.outlinks] == ["https://plain.example.net/"]


# ---------- redirect resolution ----------
def client(routes):
    def h(req):
        status, loc = routes.get(str(req.url), (200, None))
        return httpx.Response(status, headers={"location": loc} if loc else {})
    return httpx.AsyncClient(transport=httpx.MockTransport(h))


async def test_chain_is_followed_hop_by_hop_and_recorded():
    c = client({"https://bit.ly/a": (301, "https://t.example.net/b"), "https://t.example.net/b": (302, "https://codigix.co/services")})
    chain, final, outcome = await resolve_redirects("https://bit.ly/a", settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True), c, frozenset({"codigix.co"}))
    assert (final, outcome) == ("https://codigix.co/services", "resolved")
    assert [h["url"] for h in chain] == ["https://bit.ly/a", "https://t.example.net/b", "https://codigix.co/services"]
    assert [h["status"] for h in chain][:2] == [301, 302]


async def test_loops_hop_limits_and_private_hosts_are_refused():
    loop = client({"https://a.example.net/": (302, "https://b.example.net/"), "https://b.example.net/": (302, "https://a.example.net/")})
    assert (await resolve_redirects("https://a.example.net/", settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True), loop))[2] == "unresolved:loop"
    many = client({f"https://h{i}.example.net/": (302, f"https://h{i + 1}.example.net/") for i in range(20)})
    assert (await resolve_redirects("https://h0.example.net/", settings(CRAWLEE_MAX_REDIRECT_HOPS=3, CRAWLEE_ALLOW_PRIVATE_HOSTS=True), many))[2] == "unresolved:too_many_hops"
    ssrf = client({"https://bit.ly/a": (302, "http://169.254.169.254/latest/meta-data")})
    chain, final, outcome = await resolve_redirects("https://bit.ly/a", settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True), ssrf)
    assert final is None and outcome == "unresolved:blocked_host"


# ---------- audit states / rejections ----------
@pytest.mark.parametrize("args,expected", [
    (("blocked", 403), "HTTP_403"), (("blocked", 401), "AUTH_REQUIRED"), (("http_transient", 429), "HTTP_429"),
    (("http_transient", 503), "HTTP_5XX"), (("timeout", None), "TIMEOUT"), (("blocked", None, "skipped: robots_txt"), "ROBOTS_DISALLOWED"),
    (("skipped", 200, "not HTML: image/png"), "INVALID_CONTENT_TYPE"), (("error", None, "ssl: certificate verify failed"), "TLS_ERROR"),
    (("error", None, "[Errno 11001] getaddrinfo failed"), "DNS_ERROR"),
])
def test_failures_never_look_like_no_backlink(args, expected):
    assert page_state(*args)[0] == expected
    assert page_state("ok", 200, found=0)[0] == "NO_TARGET_LINK_FOUND" and page_state("ok", 200, found=2)[0] == "TARGET_LINK_FOUND"


def test_url_rejection_reasons():
    assert url_rejection("https://glassdoor.co.in/job-listing/jv?jl=1") is None  # no platform is blacklisted
    assert url_rejection("https://linkedin.com/company/x") is None
    assert url_rejection("http://localhost/x") == "non_public_host" and url_rejection("https://x.com/a.pdf") == "unsupported_file_type"
    assert url_rejection("https://somexxx.com/") == "adult_site"


# ---------- end to end ----------
async def rows(sf, sql):
    async with sf() as s:
        return [tuple(r) for r in (await s.execute(text(sql))).all()]


async def run_pipeline(sf, st, keenable, ticks=40):
    await pipeline_service.start(sf, st, "https://codigix.co")
    worker = Worker(st, sf, FakeLLM(good(), {"queries": [{"query": "codigix seo", "category": "branded"}]}), keenable)
    for _ in range(ticks):
        await worker.tick()
        if keenable.calls and await scalar(sf, "select count(*) from crawl_queue") and await scalar(
                sf, "select count(*) from crawl_queue where status in ('pending','leased','running','retry_wait')") == 0:
            break
    return worker


async def test_redirect_link_is_a_backlink_with_chain_and_audit(sf, web):
    web.page("wrap-site.com", "/out?u=https%3A%2F%2Fcodigix.co%2Fservices", "", status=302, headers={"Location": "https://codigix.co/services"})
    web.page("src-site.com", "/", page(f'<a href="{web.url("wrap-site.com", "/out")}?u=https%3A%2F%2Fcodigix.co%2Fservices">Visit Codigix</a>'))
    await run_pipeline(sf, cfg(), Keenable([[web.url("src-site.com", "/")]]))
    assert await scalar(sf, "select destination_url from backlink_records") == "https://codigix.co/services"
    assert await scalar(sf, "select jsonb_array_length(redirect_chain) from backlink_records") == 2
    assert await scalar(sf, "select page_state from crawl_attempts where final_url like '%src-site.com%'") == "TARGET_LINK_FOUND"
    assert await scalar(sf, "select redirect_chain->0->>'outcome' from crawl_attempts where final_url like '%src-site.com%'") == "resolved"


async def test_blocked_and_robots_pages_are_not_reported_as_no_backlink(sf, web):
    web.page("deny-site.com", "/", "forbidden", status=403)
    web.page("robots-site.com", "/robots.txt", "User-agent: *\nDisallow: /private", headers={"Content-Type": "text/plain"})
    web.page("robots-site.com", "/private/x", page(""))
    web.page("empty-site.com", "/", page("<p>no links</p>"))
    web.page("link-site.com", "/", page('<a href="https://codigix.co/">c</a>'))
    urls = [web.url("deny-site.com"), web.url("robots-site.com", "/private/x"), web.url("empty-site.com"), web.url("link-site.com")]
    await run_pipeline(sf, cfg(CRAWLEE_RESPECT_ROBOTS_TXT=True), Keenable([urls]))
    got = {q.split("//")[1].split(":")[0]: s for q, s in await rows(
        sf, "select q.url, a.page_state from crawl_attempts a join crawl_queue q on q.id = a.queue_id where q.provider = 'keenable'")}
    assert got["deny-site.com"] == "HTTP_403" and got["empty-site.com"] == "NO_TARGET_LINK_FOUND"
    assert got["link-site.com"] == "TARGET_LINK_FOUND" and got["robots-site.com"] == "ROBOTS_DISALLOWED"


async def test_every_search_result_is_queued_or_rejected_with_a_reason(sf, web):
    gd = ["https://glassdoor.co.in/job-listing/jv?jl=1010291455403", "https://glassdoor.co.in/job-listing/jv?jl=1010291456552"]
    web.page("ok-site.com", "/", page(""))
    urls = [web.url("ok-site.com", "/"), *gd, gd[0], "https://codigix.co/about", "https://somexxx.com/", "https://x.com/file.pdf"]
    await run_pipeline(sf, cfg(), Keenable([urls]), ticks=6)
    assert await scalar(sf, "select count(*) from crawl_queue where url like '%glassdoor.co.in%'") == 2  # distinct jl ids stay separate
    received, rejected, unique, dup = (await rows(sf, "select results_received, jsonb_array_length(rejected), unique_urls_discovered, "
                                                   "duplicate_urls from discovery_batches order by id limit 1"))[0]
    assert received == len(urls) == rejected + unique + dup  # the numbers reconcile
    reasons = sorted(r[0] for r in await rows(sf, "select jsonb_array_elements(rejected)->>'reason' from discovery_batches"))
    assert reasons == ["adult_site", "duplicate_in_results", "own_domain", "unsupported_file_type"]


# ---------- worker reliability ----------
async def test_worker_stops_on_repeated_configuration_error(sf, monkeypatch):
    worker = Worker(cfg(), sf)

    async def boom():
        raise TypeError("BasicCrawler.__init__() got an unexpected keyword argument 'pre_navigation_hooks'")
    monkeypatch.setattr(worker, "tick", boom)
    await worker.run_forever()  # must return by itself instead of looping forever
    assert worker.stop.is_set()


async def test_alias_api_and_coverage_endpoint(sf, web, make_client):
    c = make_client([FakeProvider()])
    web.page("alias-src.com", "/", page('<a href="https://codigixinfotech.com/x">alias</a><a href="https://codigix.co/">main</a>'))
    await c.post("/discovery/pipeline/codigix.co/start")
    r = await c.post("/businesses/codigix.co/target-domains", json={"domain": "https://www.codigixinfotech.com/about"})
    assert r.status_code == 201 and r.json()["target_domains"] == ["codigix.co", "codigixinfotech.com"]
    assert (await c.post("/businesses/codigix.co/target-domains", json={"domain": "codigixinfotech.com"})).json()["target_domains"] \
        == ["codigix.co", "codigixinfotech.com"]  # idempotent
    st = cfg()
    keenable = Keenable([[web.url("alias-src.com")]])
    worker = Worker(st, sf, FakeLLM(good(), {"queries": [{"query": "codigix seo", "category": "branded"}]}), keenable)
    for _ in range(30):
        await worker.tick()
        if await scalar(sf, "select count(*) from discovery_batches where status in ('COMPLETED','PARTIAL_FAILURE')"):
            break
    assert await scalar(sf, "select count(*) from backlink_records") == 2  # main + the declared alias, one page
    cov = (await c.get("/discovery/pipeline/codigix.co/batches/1/coverage")).json()
    assert cov["search"]["reconciles"] and cov["pages"]["pages_with_target_link"] == 1 and cov["pages"]["link_occurrences"] == 2
    assert cov["not_yet_attempted"] == 0 and cov["pages_by_state"] == {"TARGET_LINK_FOUND": 1}
    assert (await c.get("/discovery/pipeline/codigix.co/batches/99/coverage")).status_code == 404


def test_platform_style_fixtures_use_the_generic_extractor():
    job = ('<html><body><main><h1>SEO Executive</h1><div class="employer"><a href="/Overview/x">Codigix</a> '
           '<a href="https://codigix.co/careers" rel="nofollow noopener">Company website</a></div></main></body></html>')
    r = ex(job, src="https://www.glassdoor.co.in/job-listing/jv?jl=1")
    assert [(b.target_url, b.is_nofollow) for b in r.backlinks] == [("https://codigix.co/careers", True)]
    from app.crawler.platforms import classify_platform
    assert classify_platform("https://www.glassdoor.co.in/job-listing/jv?jl=1") == ("glassdoor", "job")
    assert classify_platform("https://some-blog.example.org/a")[0] == "web"


async def test_js_shell_is_recorded_not_reported_as_no_backlink(sf, web):
    shell = '<html><head><title>app</title></head><body><div id="root"></div><script src="a.js"></script><script src="b.js"></script><script src="c.js"></script></body></html>'
    web.page("spa-site.com", "/", shell)
    await run_pipeline(sf, cfg(CRAWLEE_PLAYWRIGHT_ENABLED=False), Keenable([[web.url("spa-site.com")]]))
    assert await scalar(sf, "select page_state from crawl_attempts a join crawl_queue q on q.id = a.queue_id where q.provider = 'keenable'") \
        == "JS_RENDER_REQUIRED"
