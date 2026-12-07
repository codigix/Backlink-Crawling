"""GMB seed filtering: direct profile URLs, safe redirect resolution (HEAD/GET, schemes, malformed Location), and the seed API.
No internet: the real resolver runs over httpx.MockTransport."""
import httpx
import pytest

from app.crawler.redirects import resolve_redirects
from app.services import seed_service
from app.utils.gmb import is_direct_gmb_profile, is_gmb_destination, is_gmb_short_candidate
from tests.conftest import FakeProvider, scalar, settings

URL = "/api/v1/backlinks/seed-urls"
ST = settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_MAX_REDIRECT_HOPS=5)
MAPS = "https://www.google.com/maps/place/Foo+Plumbing/@1,2,3z"


def mock(routes: dict, seen: list | None = None, head: dict | None = None):
    """routes: url -> (status, location|None) for GET (and HEAD unless `head` overrides that url)."""
    def h(req: httpx.Request):
        if seen is not None:
            seen.append((req.method, str(req.url)))
        table = head if (req.method == "HEAD" and head and str(req.url) in head) else routes
        if str(req.url) not in table:
            return httpx.Response(200)
        status, loc = table[str(req.url)]
        return httpx.Response(status, headers={"location": loc} if loc else {})
    return httpx.AsyncClient(transport=httpx.MockTransport(h))


async def resolve(routes, url, st=ST, seen=None, head=None):
    return await resolve_redirects(url, st, mock(routes, seen, head), frozenset())


# ---------- direct profile matching ----------
@pytest.mark.parametrize("u", ["https://g.page/foo-biz", "http://G.PAGE/foo-biz/", "https://g.page./foo", "https://g.page/r/AbC123/review",
                               "https://www.google.com/maps/place/Foo/@1,2,3z", "https://google.com/maps/place/Foo+Bar", "https://www.google.com//maps//place//Foo/",
                               "https://www.google.com/maps/%70lace/Foo", "https://business.google.com/n/123/profile", "https://business.google.com/n/123", "https://business.google.com/dashboard/l/123",
                               "https://business.google.com/insights/l/456/x", "https://business.google.com/u/0/dashboard/l/123", "https://Business.Google.com./n/9/"])
def test_direct_gmb_profiles_are_matched(u):
    assert is_direct_gmb_profile(u)


@pytest.mark.parametrize("u", ["https://www.google.com/search?q=maps/place/x", "https://docs.google.com/document/d/1/edit", "https://drive.google.com/file/d/x/view",
                               "https://accounts.google.com/signin", "https://sites.google.com/view/foo", "https://www.google.com/maps", "https://www.google.com/maps/place",
                               "https://www.google.com/maps/place/", "https://www.google.com/maps/search/plumber", "https://www.google.com/maps/dir/a/b",
                               "https://maps.google.com/", "https://maps.google.com/maps?q=x", "https://g.page/", "https://business.google.com/", "https://business.google.com/dashboard", "https://business.google.com/locations",
                               "https://business.google.com/create", "https://business.google.com/agencysignup", "https://business.google.com/n/abc",
                               "https://business.google.com/n/", "https://business.google.com/dashboard/l/", "https://business.google.com/l/123",
                               "https://business.google.com/signin", "https://share.google/",
                               "https://example.com/maps/place/x", "https://example.com/g.page/foo", "https://notg.page/foo", "https://g.page.evil.com/foo",
                               "https://google.com.evil.com/maps/place/x", "https://example.com/?u=https://g.page/foo", "https://www.google.com/mapsplace/foo"])
def test_unrelated_google_urls_are_not_direct_profiles(u):
    assert not is_direct_gmb_profile(u)


def test_short_candidates():
    assert is_gmb_short_candidate("https://share.google/AbC") and is_gmb_short_candidate("https://maps.app.goo.gl/AbC")
    assert not is_gmb_short_candidate("https://share.google/") and not is_gmb_short_candidate("https://notshare.google/x")
    assert not is_gmb_short_candidate("https://share.google.evil.com/x") and not is_gmb_short_candidate("https://goo.gl/x")


# ---------- resolver ----------
async def test_head_200_get_301_reveals_gmb_destination():
    hop = "https://www.google.com/share.google?q=ID1"
    routes = {"https://share.google/ID1": (302, hop), hop: (301, MAPS), MAPS: (200, None)}
    seen: list = []
    chain, final, outcome = await resolve(routes, "https://share.google/ID1", seen=seen, head={hop: (200, None)})  # HEAD would say 200 here
    assert (outcome, final) == ("resolved", MAPS) and is_gmb_destination(final)
    assert [m for m, u in seen if "share.google" in u] == ["GET", "GET"]  # Google share hops use one GET, never HEAD
    assert [m for m, u in seen if u == MAPS] == ["HEAD"]  # ordinary hop: still HEAD (no duplicate requests)


async def test_get_reveals_ordinary_destination():
    hop = "https://www.google.com/share.google?q=ID2"
    routes = {"https://share.google/ID2": (302, hop), hop: (301, "https://example.org/site")}
    _, final, outcome = await resolve(routes, "https://share.google/ID2", head={hop: (200, None)})
    assert (outcome, final) == ("resolved", "https://example.org/site") and not is_gmb_destination(final)


async def test_both_terminal_responses():
    chain, final, outcome = await resolve({"https://share.google/T": (200, None)}, "https://share.google/T")
    assert (outcome, final) == ("resolved", "https://share.google/T") and len(chain) == 1
    chain, final, outcome = await resolve({"https://short.example.net/x": (200, None)}, "https://short.example.net/x", head={"https://short.example.net/x": (200, None)})
    assert outcome == "resolved"


async def test_head_rejected_falls_back_to_get_for_ordinary_hosts():
    seen: list = []
    routes = {"https://short.example.net/x": (302, "https://example.org/y")}
    _, final, outcome = await resolve(routes, "https://short.example.net/x", seen=seen, head={"https://short.example.net/x": (405, None)})
    assert (outcome, final) == ("resolved", "https://example.org/y")
    assert [m for m, _ in seen][:2] == ["HEAD", "GET"]


@pytest.mark.parametrize("loc", ["javascript:alert(1)", "http://[bad", "http://", "data:text/html,<script>1</script>",
                                 "file:///etc/passwd", "ftp://files.example.org/x", "gopher://x.example.org/"])
async def test_unsafe_or_malformed_redirects_are_never_followed(loc):
    seen: list = []
    _, final, outcome = await resolve({"https://share.google/Z": (302, loc)}, "https://share.google/Z", seen=seen)
    assert final is None and outcome.startswith("unresolved:") and outcome != "unresolved:loop"
    assert len(seen) == 1  # only the first hop was requested


@pytest.mark.parametrize("loc", ["http://127.0.0.1/admin", "http://localhost/x", "http://169.254.169.254/latest/meta-data", "http://10.0.0.5/", "http://[::1]/"])
async def test_private_and_local_destinations_remain_blocked(loc):
    seen: list = []
    _, final, outcome = await resolve({"https://share.google/P": (302, loc)}, "https://share.google/P", seen=seen)
    assert final is None and outcome == "unresolved:blocked_host" and len(seen) == 1


async def test_loops_hop_limit_timeout_and_connection_errors():
    loop = {"https://share.google/L1": (302, "https://share.google/L2"), "https://share.google/L2": (302, "https://share.google/L1")}
    assert (await resolve(loop, "https://share.google/L1"))[2] == "unresolved:loop"
    many = {f"https://share.google/H{i}": (302, f"https://share.google/H{i + 1}") for i in range(20)}
    assert (await resolve(many, "https://share.google/H0", settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_MAX_REDIRECT_HOPS=3)))[2] == "unresolved:too_many_hops"
    for exc, name in ((httpx.ReadTimeout("t"), "ReadTimeout"), (httpx.ConnectError("c"), "ConnectError")):
        def boom(req, exc=exc):
            raise exc
        c = httpx.AsyncClient(transport=httpx.MockTransport(boom))
        _, final, outcome = await resolve_redirects("https://share.google/E", ST, c, frozenset())
        assert final is None and outcome == f"unresolved:{name}"


# ---------- seed API (real resolver over the mock transport) ----------
@pytest.fixture
def net(monkeypatch):
    state = {"routes": {}, "calls": []}
    real = seed_service.resolve_redirects

    async def patched(url, settings_, client, stop, gate):
        state["calls"].append(url)
        return await real(url, settings_, mock(state["routes"]), stop, gate)
    monkeypatch.setattr(seed_service, "resolve_redirects", patched)
    return state


def client_for(make_client):
    return make_client([FakeProvider()], CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_RESPECT_ROBOTS_TXT=False)


async def queue_urls(sf):
    from sqlalchemy import text
    async with sf() as s:
        return [r[0] for r in (await s.execute(text("select url from crawl_queue order by id")))]


async def test_control_character_seed_is_a_per_seed_rejection_not_a_500(make_client, sf, net):
    c = client_for(make_client)
    bad = ["https://share.google/\x00", "https://share.google/a\x07b", "https://share.google/\x7f", "https://share.google:99999/x"]
    r = await c.post(URL, json={"target_domain": "codigix.co", "seed_urls": [*bad, "https://example.com/ok"]})
    assert r.status_code == 202, r.text
    j = r.json()
    assert j["seeds_queued"] == 1 and await queue_urls(sf) == ["https://example.com/ok"]
    rejected = {x["seed"]: x["reason"] for x in j["seeds_rejected"]}
    assert all(b in rejected for b in bad[:3]) and rejected[bad[0]] == "contains control characters"
    assert not any("\x00" in u or "\x07" in u for u in await queue_urls(sf))


async def test_javascript_redirect_seed_is_rejected_not_500_and_not_queued(make_client, sf, net):
    net["routes"] = {"https://share.google/JS": (302, "javascript:alert(1)"), "https://share.google/FTP": (302, "ftp://x.example.org/f")}
    r = await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://share.google/JS", "https://share.google/FTP", "https://example.com/ok"]})
    assert r.status_code == 202
    assert [x["reason"] for x in r.json()["seeds_rejected"]] == ["unsafe_redirect", "unsafe_redirect"]
    assert await queue_urls(sf) == ["https://example.com/ok"]


async def test_mixed_batch_gmb_direct_short_unrelated_and_malformed(make_client, sf, net):
    hop = "https://www.google.com/share.google?q=ID1"
    net["routes"] = {"https://share.google/ID1": (302, hop), hop: (301, MAPS), MAPS: (200, None),
                     "https://share.google/ORD": (302, "https://example.org/site"), "https://example.org/site": (200, None)}
    direct = ["https://g.page/foo-biz", MAPS, "https://business.google.com/n/123", "https://G.PAGE./foo/"]
    unrelated = ["https://www.google.com/search?q=x", "https://docs.google.com/document/d/1/edit", "https://drive.google.com/file/d/x/view",
                 "https://accounts.google.com/", "https://sites.google.com/view/foo", "https://www.google.com/maps", "https://maps.google.com/",
                 "https://share.google/"]
    seeds = ["https://share.google/ID1", "https://share.google/ORD", *direct, *unrelated, "https://share.google/\x00", "https://example.com/ok"]
    r = await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": seeds})
    assert r.status_code == 202, r.text
    rej = {x["seed"]: x["reason"] for x in r.json()["seeds_rejected"]}
    assert [s for s, why in rej.items() if why == "excluded_gmb_link"] == ["https://share.google/ID1", *direct]
    q = await queue_urls(sf)
    assert sorted(q) == sorted(["https://share.google/ORD", *unrelated, "https://example.com/ok"])
    assert not [u for u in q if "g.page" in u.lower() or "/maps/place/" in u or "business.google.com" in u or "ID1" in u]
    assert net["calls"] == ["https://share.google/ID1", "https://share.google/ORD"]  # no resolver call for direct or unrelated Google URLs
    assert await scalar(sf, "select count(*) from crawl_queue where url ilike '%g.page%' or url ilike '%place%'") == 0


async def test_all_gmb_batch_is_422_and_nothing_queued(make_client, sf, net):
    r = await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://g.page/a", "https://business.google.com/n/1"]})
    assert r.status_code == 422 and await scalar(sf, "select count(*) from crawl_queue") == 0


async def test_maps_short_link_is_classified_by_destination(make_client, sf, net):
    net["routes"] = {"https://maps.app.goo.gl/P": (302, MAPS), "https://maps.app.goo.gl/R": (302, "https://www.google.com/maps/dir/a/b")}
    r = await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://maps.app.goo.gl/P", "https://maps.app.goo.gl/R"]})
    assert [x["seed"] for x in r.json()["seeds_rejected"]] == ["https://maps.app.goo.gl/P"] and r.json()["seeds_queued"] == 1


# ---------- hostname validation: invalid hosts never produce a request ----------
BAD_HOSTS = ["https://exa%20mple.com/", "https://exa mple.com/", "https://exa\\mple.com/", "https://user:pw@example.com/", "https://example.com@evil.com/",
             "https://-bad.example.com/", "https://bad-.example.com/", "https://a..b.com/", "https://" + "a" * 64 + ".com/", "https://xn--.com/",
             "https://example.com:99999/", "https://example.com:abc/", "https://example.com:/", "https://1.2.3/", "https://999.1.1.1/", "https://[::1/",
             "https://[zz::1]/", "https://[1.2.3.4]/", "ftp://example.com/", "https://example.com\x00/", "https://example.com\t/", "https:///x", "https://.com/"]


@pytest.mark.parametrize("u", BAD_HOSTS)
async def test_malformed_initial_hosts_are_never_requested(u):
    seen: list = []
    _, final, outcome = await resolve({}, u, seen=seen)
    assert final is None and outcome.startswith("unresolved:") and seen == []


@pytest.mark.parametrize("loc", ["https://exa%20mple.com/", "https://user@evil.com/", "https://a..b.com/", "https://example.com:99999/", "https://[::1/"])
async def test_malformed_redirect_hosts_are_never_requested(loc):
    seen: list = []
    _, final, outcome = await resolve({"https://share.google/H": (302, loc)}, "https://share.google/H", seen=seen)
    assert final is None and outcome.startswith("unresolved:") and len(seen) == 1


@pytest.mark.parametrize("u", ["https://example.com/", "http://sub.example.co.uk:8080/x", "https://xn--bcher-kva.de/", "https://bücher.de/", "https://example.com./",
                               "https://my_host.example.com/", "https://8.8.8.8/", "https://[2001:4860:4860::8888]/"])
def test_valid_hosts_pass_syntax_gate(u):
    from app.utils.netsafe import url_is_well_formed
    assert url_is_well_formed(u)


async def test_seed_with_invalid_host_is_rejected_per_seed(make_client, sf, net):
    c = client_for(make_client)
    r = await c.post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://share.google@evil.com/x", "https://exa%20mple.com/", "https://example.com/ok"]})
    assert r.status_code == 202 and r.json()["seeds_queued"] == 1 and len(r.json()["seeds_rejected"]) == 2 and net["calls"] == []
    assert await queue_urls(sf) == ["https://example.com/ok"]


async def test_redirect_to_invalid_host_rejects_the_seed(make_client, sf, net):
    net["routes"] = {"https://share.google/BH": (302, "https://exa%20mple.com/x")}
    r = await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://share.google/BH", "https://example.com/ok"]})
    assert [x["reason"] for x in r.json()["seeds_rejected"]] == ["unsafe_redirect"] and await queue_urls(sf) == ["https://example.com/ok"]


# ---------- unresolved short links: pending, bounded retries, never crawled unverified ----------
@pytest.mark.parametrize("failure", ["timeout", "refused", "loop", "hops", "blocked"])
async def test_unresolved_short_link_is_held_not_queued_not_gmb(make_client, sf, net, monkeypatch, failure):
    if failure == "loop":
        net["routes"] = {"https://share.google/U": (302, "https://share.google/V"), "https://share.google/V": (302, "https://share.google/U")}
    elif failure == "hops":
        net["routes"] = {f"https://share.google/{c}": (302, f"https://share.google/{chr(ord(c) + 1)}") for c in "UVWXYZ"}
    elif failure == "blocked":
        net["routes"] = {"https://share.google/U": (302, "http://169.254.169.254/latest")}
    elif failure in ("timeout", "refused"):
        exc = httpx.ReadTimeout("t") if failure == "timeout" else httpx.ConnectError("c")
        real = resolve_redirects  # the module-level original (the `net` fixture already replaced seed_service's)

        async def boom(url, st, client, stop, gate):
            def h(req):
                raise exc
            return await real(url, st, httpx.AsyncClient(transport=httpx.MockTransport(h)), stop, gate)
        monkeypatch.setattr(seed_service, "resolve_redirects", boom)
    r = await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://share.google/U", "https://example.com/ok"]})
    j = r.json()
    assert r.status_code == 202 and j["seeds_rejected"] == [] and j["seeds_queued"] == 1
    assert [p["seed"] for p in j["seeds_pending_verification"]] == ["https://share.google/U"] and j["seeds_pending_verification"][0]["reason"].startswith("unresolved:")
    assert await queue_urls(sf) == ["https://example.com/ok"]  # ordinary seed untouched, short link NOT admitted
    for _ in range(2):  # resubmission never duplicates the pending row
        await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://share.google/U"]})
    assert await scalar(sf, "select count(*) from pending_seed_verifications") == 1 and await scalar(sf, "select count(*) from crawl_queue") == 1


async def test_only_unresolved_seeds_is_202_not_422(make_client, sf, net):
    net["routes"] = {"https://share.google/U": (302, "http://10.0.0.1/")}
    r = await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": ["https://share.google/U"]})
    assert r.status_code == 202 and r.json()["seeds_queued"] == 0 and len(r.json()["seeds_pending_verification"]) == 1


async def make_pending(sf, make_client, net, url="https://share.google/U"):
    net["routes"] = {url: (302, "http://10.0.0.1/")}
    await client_for(make_client).post(URL, json={"target_domain": "codigix.co", "seed_urls": [url]})
    from sqlalchemy import text
    async with sf() as s, s.begin():
        await s.execute(text("update pending_seed_verifications set next_attempt_at = now() - interval '1 minute'"))


async def test_pending_seed_is_admitted_once_destination_is_confirmed_ordinary(make_client, sf, net):
    await make_pending(sf, make_client, net)
    assert await seed_service.verify_pending(sf, ST) == 1 and await scalar(sf, "select status from pending_seed_verifications") == "pending"  # still blocked: backoff
    assert await scalar(sf, "select attempts from pending_seed_verifications") == 2 and await scalar(sf, "select count(*) from crawl_queue") == 0
    from sqlalchemy import text
    async with sf() as s, s.begin():
        await s.execute(text("update pending_seed_verifications set next_attempt_at = now() - interval '1 minute'"))
    net["routes"] = {"https://share.google/U": (302, "https://example.org/real")}
    assert await seed_service.verify_pending(sf, ST) == 1
    assert await scalar(sf, "select status from pending_seed_verifications") == "admitted"
    assert await queue_urls(sf) == ["https://share.google/U"] and await seed_service.verify_pending(sf, ST) == 0  # admitted once, nothing due


async def test_pending_seed_confirmed_gmb_is_excluded_never_queued(make_client, sf, net):
    await make_pending(sf, make_client, net)
    net["routes"] = {"https://share.google/U": (302, MAPS)}
    await seed_service.verify_pending(sf, ST)
    assert await scalar(sf, "select concat_ws('|', status, reason) from pending_seed_verifications") == "excluded|excluded_gmb_link"
    assert await scalar(sf, "select count(*) from crawl_queue") == 0


async def test_pending_seed_is_abandoned_after_bounded_retries_but_kept(make_client, sf, net):
    from sqlalchemy import text
    await make_pending(sf, make_client, net)
    for _ in range(len(seed_service.RETRY_BACKOFF_SECONDS) + 2):
        await seed_service.verify_pending(sf, ST)
        async with sf() as s, s.begin():
            await s.execute(text("update pending_seed_verifications set next_attempt_at = now() - interval '1 minute' where status = 'pending'"))
    assert await scalar(sf, "select concat_ws('|', status, attempts, reason, url) from pending_seed_verifications") == \
        f"abandoned|{len(seed_service.RETRY_BACKOFF_SECONDS) + 1}|unresolved:blocked_host|https://share.google/U"
    assert await scalar(sf, "select count(*) from crawl_queue") == 0


async def test_pending_seed_verification_respects_exclusive_priority_turns(make_client, sf, net):
    """Scheduler on: a business without an active turn gets no short-link fetch; with a turn it is verified. Off: unchanged (tests above)."""
    from sqlalchemy import text
    from app.services import scheduler
    await make_pending(sf, make_client, net)
    on = settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_MAX_REDIRECT_HOPS=5, SCHEDULER_ENABLED=True)
    fetched = []
    orig = seed_service.admission_verdict

    async def spy(sf_, st_, url):
        fetched.append(url)
        return await orig(sf_, st_, url)

    seed_service.admission_verdict = spy
    try:
        assert await seed_service.verify_pending(sf, on) == 0 and fetched == []  # no turn: nothing fetched, row untouched
        assert await scalar(sf, "select attempts from pending_seed_verifications") == 1
        async with sf() as s, s.begin():
            bid = (await s.execute(text("select business_id from pending_seed_verifications"))).scalar_one()
        await scheduler.tick(sf, on)  # the business gets its turn
        assert await scalar(sf, "select status from execution_turns where business_id = :b", b=bid) == "active"
        assert await seed_service.verify_pending(sf, on) == 1 and len(fetched) == 1
    finally:
        seed_service.admission_verdict = orig
