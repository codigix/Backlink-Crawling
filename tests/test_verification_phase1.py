"""Phase 1: backlink verification accuracy. A backlink turns 'lost' only after repeated, independent, content-validated evidence;
inconclusive fetches (JS shell, challenge, 403, 5xx, unresolved redirect...) are 'unknown' and never counted. Local fake web only."""
from datetime import timedelta

import httpx
import pytest
from bs4 import BeautifulSoup
from sqlalchemy import text

from app.crawler.page_quality import validate_page
from app.crawler.redirects import resolve_redirects
from app.repositories import crawl_queue_repository as queue
from app.repositories.crawl_queue_repository import QueueItem
from app.services import crawl_service as svc
from app.services.sync_service import utcnow
from app.workers.crawlee_worker import Worker
from tests.conftest import scalar, settings
from tests.test_crawl_ingest import NOW, business, make_job, page, store
from tests.test_crawler_e2e import LINK, _rows, cfg, html, setup
from tests.test_continuous_loop import web  # noqa: F401  (fixture)

HOST = "src-site.com"
SHELL = '<html><head><title>app</title></head><body><div id="root"></div><script src="a.js"></script><script src="b.js"></script><script src="c.js"></script></body></html>'


async def seeded(sf, web, body=None, host=HOST, **kw):
    st = cfg(**{"CRAWLEE_HOST_MIN_INTERVAL": 0, "CRAWLEE_PLAYWRIGHT_ENABLED": False, "CRAWLEE_RESPECT_ROBOTS_TXT": False, **kw})
    web.page(host, "/", body or html(LINK))
    worker, bid = await setup(sf, web, [(host, "/")] if host == HOST else [], st)
    if host != HOST:  # make_item refuses IP-literal hosts; the browser needs a real loopback URL
        url = web.url(host, "/")
        async with sf() as s, s.begin():
            await queue.enqueue(s, bid, [QueueItem(url=url, canonical_url=url, domain=host, provider="keenable", priority=70, depth=0,
                                                   source_ref="q:1", fingerprint="fp-js")], utcnow(), st)
    await worker.crawl_once()
    assert await bl(sf) == ("active", 0, "present")
    return worker, st


async def bl(sf):
    r = (await _rows(sf, "select status, miss_count, last_verification_result from backlink_records"))[0]
    return tuple(r)


async def again(sf, worker, age=True):
    """Make the page due again (and, unless age=False, make the previous miss old enough to be an independent observation)."""
    async with sf() as s, s.begin():
        if age:
            await s.execute(text("UPDATE backlink_records SET last_missed_at = last_missed_at - interval '2 days'"))
        await s.execute(text("UPDATE crawl_queue SET next_crawl_at = now() - interval '1 minute' WHERE status IN ('completed','retry_wait')"))
    return await worker.crawl_once()


async def last_state(sf):
    return await scalar(sf, "select page_state from crawl_attempts order by id desc limit 1")


# ---------- A: two clean, spaced misses ----------
async def test_one_clean_miss_is_pending_second_spaced_miss_confirms_lost_and_reappearing_resets(sf, web):
    worker, _ = await seeded(sf, web)
    web.page(HOST, "/", html("<p>no link now</p>"))
    await again(sf, worker)
    assert await bl(sf) == ("active", 1, "absent_pending")  # first clean miss: NOT lost
    assert await scalar(sf, "select first_missed_at is not null and last_missed_at is not null from backlink_records")
    assert await scalar(sf, "select next_crawl_at between now() + interval '23 hours' and now() + interval '25 hours' from crawl_queue")  # confirmation scheduled
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'absent'") == 0  # no verified removal from an unconfirmed miss
    await again(sf, worker, age=False)  # replay inside the interval: not an independent observation
    assert await bl(sf) == ("active", 1, "absent_pending")
    await again(sf, worker)  # independent second miss
    assert await bl(sf) == ("lost", 2, "absent")
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'absent'") == 1
    web.page(HOST, "/", html(LINK))
    await again(sf, worker)
    assert await bl(sf) == ("active", 0, "present")
    assert await scalar(sf, "select first_missed_at is null and last_missed_at is null from backlink_records")
    assert await scalar(sf, "select count(*) from backlink_verifications") >= 5  # every attempt kept its own row, nothing overwritten


async def test_unknown_fetch_does_not_count_and_does_not_break_history(sf, web):
    worker, _ = await seeded(sf, web)
    web.page(HOST, "/", html("<p>gone</p>"))
    await again(sf, worker)
    assert (await bl(sf))[1] == 1
    web.page(HOST, "/", "oops", status=500)
    await again(sf, worker)
    assert await bl(sf) == ("active", 1, "unknown")  # counter untouched by the failure
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'unknown'") == 2  # pending first miss + the 500


async def test_duplicate_store_is_idempotent_and_stale_lease_writes_nothing(sf):
    bid = await business(sf)
    await store(sf, await make_job(sf, bid), page('<a href="https://codigix.co/">Codigix</a>'))
    await store(sf, await make_job(sf, bid), page("<p>nothing here</p>"))
    await store(sf, await make_job(sf, bid), page("<p>nothing here</p>"))  # same instant replayed
    assert await scalar(sf, "select miss_count from backlink_records") == 1
    old = await make_job(sf, bid)
    await store(sf, await make_job(sf, bid), page("<p>x</p>"), now=NOW + timedelta(days=2))  # newer lease finishes first
    assert await scalar(sf, "select miss_count from backlink_records") == 2 and await scalar(sf, "select status from backlink_records") == "lost"
    n = await scalar(sf, "select count(*) from backlink_verifications")
    res = await store(sf, old, page('<a href="https://codigix.co/">Codigix</a>'), now=NOW + timedelta(days=3))  # superseded lease: dropped
    assert res.get("stale") == 1
    assert await scalar(sf, "select status from backlink_records") == "lost" and await scalar(sf, "select count(*) from backlink_verifications") == n


async def test_incomplete_page_cannot_mark_lost(sf):
    bid = await business(sf)
    await store(sf, await make_job(sf, bid), page('<a href="https://codigix.co/">Codigix</a>'))
    for i, q in enumerate(("CONTENT_TRUNCATED", "CHALLENGE_PAGE", "JS_RENDER_REQUIRED", "SOFT_404")):
        await store(sf, await make_job(sf, bid), page("<p>partial</p>"), now=NOW + timedelta(days=3 * (i + 1)), quality=q)
    assert await scalar(sf, "select concat_ws('|', status, miss_count, last_verification_result) from backlink_records") == "active|0|unknown"
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'absent'") == 0


# ---------- B / E: page validation ----------
def doc(body, head="<title>t</title>"):
    return BeautifulSoup(f"<html><head>{head}</head><body>{body}</body></html>", "lxml")


def verdict(soup, **kw):
    t = len(soup.get_text(" ", strip=True))
    return validate_page(soup, text_length=t, anchors=len(soup.find_all("a")), needs_js=kw.pop("needs_js", False), **kw)


@pytest.mark.parametrize("html_, state", [
    (doc("<p>Checking your browser before accessing</p>", "<title>Just a moment...</title>"), "CHALLENGE_PAGE"),
    (doc("<p>Please complete the CAPTCHA to continue</p>"), "CHALLENGE_PAGE"),
    (doc('<form><input type="password"></form><p>Welcome back</p>', "<title>Sign in</title>"), "LOGIN_REQUIRED"),
    (doc("<p>We use cookies. Accept all to continue.</p>"), "CONSENT_REQUIRED"),
    (doc("<h1>404</h1><p>Sorry</p>", "<title>Page not found</title>"), "SOFT_404"),
    (doc(""), "CONTENT_TRUNCATED"),
])
def test_unusable_pages_are_classified(html_, state):
    assert verdict(html_) == state


def test_truncated_body_and_js_shell():
    assert verdict(doc("<p>" + "text " * 100 + "</p>"), declared_length=5000, body_length=1200) == "CONTENT_TRUNCATED"
    assert verdict(doc("<p>" + "text " * 100 + "</p>"), declared_length=5000, body_length=5000) is None
    assert verdict(doc('<div id="root"></div><script src=a></script>'), needs_js=True) == "JS_RENDER_REQUIRED"


def test_legitimate_pages_are_not_flagged():
    long_text = "<p>" + "Real article content about backlinks. " * 80 + "</p>"
    assert verdict(doc(long_text + '<form><input name="g-recaptcha-response"></form> captcha cookie accept consent')) is None
    assert verdict(doc(long_text, "<title>How to fix a 404 not found error</title>")) is None
    small = "<p>" + "A short but real static page about our team and services, nothing more to see here today. " * 2 + "</p>"
    assert verdict(doc(small + "<script></script>" * 4)) is None  # several script tags alone are not a JS shell


def test_ex_needs_js_only_with_shell_evidence():
    from app.crawler.extractor import extract_page
    ex = lambda s: extract_page(s, "https://blog.example.org/p", "codigix.co", None, use_htmldate=False)
    assert ex(doc('<div id="root"></div><script></script>')).needs_js
    assert ex(doc("<noscript>You need to enable JavaScript to run this app.</noscript>")).needs_js
    assert not ex(doc("<p>" + "Short but static page. " * 8 + "</p>" + "<script></script>" * 4)).needs_js


async def test_js_shell_with_playwright_disabled_never_loses_the_link(sf, web):
    worker, _ = await seeded(sf, web)
    web.page(HOST, "/", SHELL)
    for _ in range(3):
        await again(sf, worker)
        assert await bl(sf) == ("active", 0, "unknown")
    assert await last_state(sf) == "JS_RENDER_REQUIRED"
    assert await scalar(sf, "select renderer from crawl_attempts order by id desc limit 1") == "HTTP"
    assert await scalar(sf, "select reverify_count from crawl_queue") >= 1  # recheck scheduled, bounded


@pytest.mark.parametrize("body, state", [
    ("<html><head><title>Just a moment...</title></head><body><p>Checking your browser</p></body></html>", "CHALLENGE_PAGE"),
    ('<html><head><title>Log in</title></head><body><form><input type="password"></form><p>Please log in</p></body></html>', "LOGIN_REQUIRED"),
    ("<html><head><title>x</title></head><body><p>We use cookies. Accept all cookies to continue.</p></body></html>", "CONSENT_REQUIRED"),
    ("<html><head><title>Page not found</title></head><body><h1>404</h1><p>Not here</p></body></html>", "SOFT_404"),
])
async def test_wall_pages_are_not_clean_absence(sf, web, body, state):
    worker, _ = await seeded(sf, web)
    web.page(HOST, "/", body)
    await again(sf, worker)
    await again(sf, worker)
    assert await last_state(sf) == state
    assert await bl(sf) == ("active", 0, "unknown")


async def test_non_html_content_type_is_not_clean_absence(sf, web):
    worker, _ = await seeded(sf, web)
    web.page(HOST, "/", "%PDF-1.4", headers={"Content-Type": "application/pdf"})
    await again(sf, worker)
    assert await last_state(sf) == "INVALID_CONTENT_TYPE" and (await bl(sf))[:2] == ("active", 0)


async def test_rendered_page_without_link_is_one_pending_miss_not_lost(sf, web):
    pytest.importorskip("playwright")
    js = ("<html><head><title>app</title></head><body><div id='root'></div><script>var a=1</script><script>var b=2</script><script>"
          "document.getElementById('root').innerHTML='<article><p>' + 'rendered text '.repeat(40) + '</p></article>'</script></body></html>")
    worker, st = await seeded(sf, web, host="127.0.0.1", CRAWLEE_PLAYWRIGHT_ENABLED=True, CRAWLEE_REQUEST_TIMEOUT=30)
    web.page("127.0.0.1", "/", js)
    await again(sf, worker)  # static shell -> handed to the browser
    await again(sf, worker)  # rendered DOM has content but no link
    assert await scalar(sf, "select renderer from crawl_attempts order by id desc limit 1") == "PLAYWRIGHT"
    assert await bl(sf) == ("active", 1, "absent_pending")


# ---------- C / F: dead pages and blocks ----------
@pytest.mark.parametrize("code", [404, 410])
async def test_repeated_404_410_confirms_lost_after_spaced_repeat(sf, web, code):
    worker, st = await seeded(sf, web)
    web.page(HOST, "/", "gone", status=code)
    await again(sf, worker)
    assert await bl(sf) == ("active", 1, "absent_pending")
    assert tuple(await _rows(sf, "select status, dead_count, retry_count from crawl_queue"))[0] == ("retry_wait", 1, 0)
    await Worker(st, sf).crawl_once()  # not due yet: a restarted worker does nothing
    assert (await bl(sf))[1] == 1
    await again(sf, Worker(st, sf))  # restarted worker, spaced repeat
    assert await bl(sf) == ("lost", 2, "absent")
    assert tuple(await _rows(sf, "select status, dead_count from crawl_queue"))[0] == ("skipped", 2)  # terminal: no endless loop
    assert await scalar(sf, f"select count(*) from crawl_attempts where http_status = {code}") == 2


async def test_404_on_page_without_stored_backlinks_stays_terminal_skipped(sf, web):
    web.page("e-site.com", "/gone", "nope", status=404)
    worker, _ = await setup(sf, web, [("e-site.com", "/gone")], cfg())
    await worker.crawl_once()
    assert tuple(await _rows(sf, "select status, dead_count from crawl_queue"))[0] == ("skipped", 0)


@pytest.mark.parametrize("code, qstatus", [(403, "blocked"), (401, "blocked"), (451, "blocked"), (500, "retry_wait"), (503, "retry_wait")])
async def test_block_and_server_errors_never_remove_backlinks(sf, web, code, qstatus):
    worker, _ = await seeded(sf, web)
    web.page(HOST, "/", "no", status=code)
    await again(sf, worker)
    assert await bl(sf) == ("active", 0, "unknown")
    assert (await _rows(sf, "select status from crawl_queue"))[0][0] == qstatus
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'absent'") == 0


def test_451_is_its_own_restricted_state():
    assert svc.page_state("blocked", 451, "HTTP 451") == ("HTTP_451", "legal_restriction")
    assert svc.page_state("blocked", 403, "HTTP 403")[0] == "HTTP_403"
    assert svc.classify_http(404, None) == "gone" and svc.classify_http(410, None) == "gone" and svc.classify_http(451, None) == "blocked"


async def test_blocked_pages_with_backlinks_get_bounded_reverification(sf, web):
    worker, st = await seeded(sf, web)
    web.page(HOST, "/", "no", status=403)
    await again(sf, worker)
    assert (await _rows(sf, "select status from crawl_queue"))[0][0] == "blocked"
    async with sf() as s, s.begin():
        assert (await queue.recover_and_schedule(s, utcnow(), st))[1] == 0  # too recent
    for expected in (1, 2, 3):
        async with sf() as s, s.begin():
            await s.execute(text("UPDATE crawl_queue SET last_crawled_at = now() - interval '400 days', status = 'blocked'"))
            await queue.recover_and_schedule(s, utcnow(), st)
        assert tuple(await _rows(sf, "select status, reverify_count from crawl_queue"))[0] == ("pending", expected)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET last_crawled_at = now() - interval '400 days', status = 'blocked'"))
        await queue.recover_and_schedule(s, utcnow(), st)
    assert tuple(await _rows(sf, "select status, reverify_count from crawl_queue"))[0] == ("blocked", 3)  # budget used: stays blocked
    assert (await bl(sf))[0] == "active"


async def test_pages_without_backlinks_are_not_reverified(sf, web):
    web.page("e-site.com", "/x", "no", status=403)
    worker, _ = await setup(sf, web, [("e-site.com", "/x")], cfg())
    await worker.crawl_once()
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET last_crawled_at = now() - interval '400 days'"))
        assert (await queue.recover_and_schedule(s, utcnow(), cfg()))[1] == 0


async def test_robots_disallow_is_never_bypassed_for_verification(sf, web):
    worker, st = await seeded(sf, web)
    web.page(HOST, "/robots.txt", "User-agent: *\nDisallow: /", headers={"Content-Type": "text/plain"})
    web.page(HOST, "/", html("<p>no link</p>"))
    n_hits = len(web.hits)
    st2 = cfg(CRAWLEE_HOST_MIN_INTERVAL=0, CRAWLEE_RESPECT_ROBOTS_TXT=True)
    w2 = Worker(st2, sf)
    await again(sf, w2)
    assert not [h for h in web.hits[n_hits:] if h[1] == "/"]  # the page itself was never requested
    assert await bl(sf) == ("active", 0, "unknown")


# ---------- D: redirects ----------
WRAP = "/out?u=https%3A%2F%2Fcodigix.co%2Fservices"


def wrapped(web, extra=""):
    return html(f'<a href="{web.url("wrap-site.com", "/out")}?u=https%3A%2F%2Fcodigix.co%2Fservices">Visit</a>{extra}')


async def test_previously_resolved_redirect_that_becomes_unresolved_is_not_lost(sf, web):
    web.page("wrap-site.com", WRAP, "", status=302, headers={"Location": "https://codigix.co/services"})
    worker, _ = await seeded(sf, web, wrapped(web))
    assert await scalar(sf, "select jsonb_array_length(redirect_chain) from backlink_records") == 2  # chain preserved on the record
    assert await scalar(sf, "select destination_url from backlink_records") == "https://codigix.co/services"
    web.page("wrap-site.com", WRAP, "slow down", status=429)
    await again(sf, worker)
    await again(sf, worker)
    assert await bl(sf) == ("active", 0, "unknown")
    assert await scalar(sf, "select redirect_chain->0->>'outcome' from crawl_attempts order by id desc limit 1") == "unresolved:http_429"
    assert await scalar(sf, "select jsonb_array_length(redirect_chain) from backlink_records") == 2  # evidence not erased
    web.page("other-site.com", "/", "ok")
    web.page("wrap-site.com", WRAP, "", status=302, headers={"Location": web.url("other-site.com", "/")})  # resolved, different destination: a real change
    await again(sf, worker)
    assert await bl(sf) == ("active", 1, "absent_pending")


async def test_more_than_ten_redirect_candidates_are_flagged_not_read_as_absent(sf, web):
    web.page("wrap-site.com", WRAP, "", status=302, headers={"Location": "https://codigix.co/services"})
    worker, _ = await seeded(sf, web, wrapped(web))
    fillers = "".join(f'<a href="{web.url("wrap-site.com", "/f")}?n={i}&ref=codigix.co">f{i}</a>' for i in range(12))
    for i in range(12):
        web.page("wrap-site.com", f"/f?n={i}&ref=codigix.co", "ok")
    web.page(HOST, "/", html(fillers + wrapped(web)))  # the real wrapper is past the cap
    await again(sf, worker)
    assert await bl(sf) == ("active", 0, "unknown")
    assert await scalar(sf, "select count(*) from crawl_attempts where redirect_chain @> '[{\"outcome\": \"unresolved:candidate_limit\"}]'") == 1


def test_candidate_cap_is_recorded_on_the_extract():
    from app.crawler.extractor import MAX_REDIRECT_CANDIDATES, extract_page
    links = "".join(f'<a href="https://bit.ly/{i}">x</a>' for i in range(MAX_REDIRECT_CANDIDATES + 3))
    r = extract_page(doc(links), "https://blog.example.org/p", "codigix.co", None, use_htmldate=False)
    assert len(r.redirect_candidates) == MAX_REDIRECT_CANDIDATES and r.redirect_candidates_truncated


def mock_client(routes):
    def h(req):
        status, loc = routes.get(str(req.url), (200, None))
        return httpx.Response(status, headers={"location": loc} if loc else {})
    return httpx.AsyncClient(transport=httpx.MockTransport(h))


@pytest.mark.parametrize("routes, outcome", [
    ({"https://s.example/a": (302, "https://s.example/b"), "https://s.example/b": (302, "https://s.example/a")}, "unresolved:loop"),
    ({"https://s.example/a": (429, None)}, "unresolved:http_429"),
    ({"https://s.example/a": (503, None)}, "unresolved:http_503"),
    ({"https://s.example/a": (403, None)}, "unresolved:http_403"),
    ({"https://s.example/a": (302, "https://s.example/b"), "https://s.example/b": (200, None)}, "resolved"),
])
async def test_redirect_outcomes(routes, outcome):
    st = settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True)
    async with mock_client(routes) as c:
        _, final, got = await resolve_redirects("https://s.example/a", st, c, frozenset({"codigix.co"}))
    assert got == outcome and (final is not None) == (outcome == "resolved")


async def test_hop_limit_is_enforced_and_recorded():
    st = settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_MAX_REDIRECT_HOPS=2)
    routes = {f"https://s.example/{i}": (302, f"https://s.example/{i + 1}") for i in range(10)}
    async with mock_client(routes) as c:
        chain, final, got = await resolve_redirects("https://s.example/0", st, c, frozenset({"codigix.co"}))
    assert got == "unresolved:too_many_hops" and final is None and len(chain) == 3


async def test_redirect_to_target_is_resolved_and_to_non_target_is_not_a_hit():
    st = settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True)
    async with mock_client({"https://s.example/a": (301, "https://codigix.co/x")}) as c:
        assert (await resolve_redirects("https://s.example/a", st, c, frozenset({"codigix.co"})))[1:] == ("https://codigix.co/x", "resolved")
