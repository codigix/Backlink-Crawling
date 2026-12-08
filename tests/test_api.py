import pytest

from app.integrations.base import ProviderDomain, ProviderResult, ProviderTimeout
from tests.conftest import FakeProvider, age_business, link, scalar


def many(n=25):
    return [link(src=f"https://s{i}.example{i % 5}.org/p", anchor="Codigix" if i % 2 else "click here",
                 rel="nofollow" if i % 4 == 0 else None, is_nofollow=i % 4 == 0) for i in range(n)]


async def onboarded(make_client, providers=None):
    p = providers or [FakeProvider(script=[ProviderResult(backlinks=many(), received=25,
                                                          domains=[ProviderDomain("example1.org", domain_rating=55)])])]
    c = make_client(p)
    r = await c.post("/discovery/onboard", json={"url": "https://codigix.co"})
    assert r.status_code == 200, r.text
    return c, p


async def test_onboard_endpoint_and_db_first(make_client):
    c, p = await onboarded(make_client)
    again = await c.post("/discovery/onboard", json={"url": "codigix.co"})
    assert again.json()["status"] == "already_exists" and p[0].calls == 1


@pytest.mark.parametrize("bad", ["", "   ", "not a url", "localhost", "http://127.0.0.1", "ftp://codigix.co", "https://.com",
                                 "http://-bad-.com", "a" * 300 + ".com"])
async def test_invalid_urls_rejected(make_client, bad):
    c = make_client([FakeProvider()])
    r = await c.post("/discovery/onboard", json={"url": bad})
    assert r.status_code == 422


async def test_failed_onboarding_returns_502(make_client):
    c = make_client([FakeProvider(script=[ProviderTimeout("t")])])
    r = await c.post("/discovery/onboard", json={"url": "codigix.co"})
    assert r.status_code == 502 and r.json()["status"] == "failed"


async def test_backlinks_accepts_domain_or_url_and_paginates(make_client):
    c, p = await onboarded(make_client)
    r = (await c.get("/backlinks/codigix.co", params={"page_size": 10, "page": 3})).json()
    assert r["pagination"] == {"page": 3, "page_size": 10, "total": 25, "total_pages": 3} and len(r["items"]) == 5
    # same business whether given as domain, www host, or full URL (slashes URL-encoded like Swagger does)
    for target in ("www.codigix.co", "https%3A%2F%2Fcodigix.co%2Fabout", "https://codigix.co/"):
        assert (await c.get(f"/backlinks/{target}")).json()["pagination"]["total"] == 25, target
    pages = [(await c.get("/backlinks/codigix.co", params={"page_size": 10, "page": i})).json() for i in (1, 2, 3)]
    ids = [x["id"] for pg in pages for x in pg["items"]]
    assert len(ids) == len(set(ids)) == 25  # no overlap/gaps across pages
    assert (await c.get("/backlinks/codigix.co", params={"page": 99})).json()["items"] == []
    assert p[0].calls == 1  # GET routes never hit providers


async def test_suffix_routes_win_over_greedy_domain_route(make_client):
    c, _ = await onboarded(make_client)
    assert "items" in (await c.get("/backlinks/https://codigix.co/referring-domains")).json()


async def test_query_validation_and_unknown_business(make_client):
    c, _ = await onboarded(make_client)
    assert (await c.get("/backlinks/codigix.co", params={"page_size": 5000})).status_code == 422
    assert (await c.get("/backlinks/codigix.co", params={"page": 0})).status_code == 422
    assert (await c.get("/backlinks/unknown-site.com")).status_code == 404
    assert (await c.get("/backlinks/not_a_domain")).status_code == 422


async def test_referring_domains_endpoint(make_client):
    c, _ = await onboarded(make_client)
    r = (await c.get("/backlinks/codigix.co/referring-domains", params={"page_size": 2})).json()
    assert r["pagination"]["total"] == 5 and len(r["items"]) == 2
    top = r["items"][0]
    assert top["backlinks_count"] == 5 and top["referring_domain"].startswith("example")
    allr = (await c.get("/backlinks/codigix.co/referring-domains")).json()["items"]
    assert next(i for i in allr if i["referring_domain"] == "example1.org")["domain_rating"] == 55


async def test_delete_business_removes_all_related_data(make_client, sf):
    keep = link(src="https://blog.keeper.org/p", dst="https://other-site.com/")
    p = FakeProvider(script=[ProviderResult(backlinks=many(), received=25, domains=[ProviderDomain("example1.org", domain_rating=55)]),
                             ProviderResult(backlinks=[keep], received=1)])
    c, _ = await onboarded(make_client, [p])
    assert (await c.post("/discovery/onboard", json={"url": "other-site.com"})).status_code == 200  # must survive
    r = await c.delete("/businesses/https://www.codigix.co/about")
    assert r.status_code == 202 and r.json()["deleted"] == "codigix.co" and r.json()["backlinks_deleted"] == 25
    tid = r.json()["task_id"]
    assert (await c.get(f"/businesses/delete-status/{tid}")).json()["status"] == "deleted"
    assert (await c.get(f"/businesses/delete-status/{tid}")).status_code == 404  # read once, then gone
    # every table holds only the surviving business's rows: 1 link, its source + observation, 1 domain, 1 sync
    for table, n in (("businesses", 1), ("backlink_records", 1), ("backlink_sources", 1), ("backlink_observations", 1),
                     ("referring_domains", 1), ("sync_history", 1)):
        assert await scalar(sf, f"select count(*) from {table}") == n, table
    assert (await c.get("/backlinks/codigix.co")).status_code == 404
    assert (await c.delete("/businesses/codigix.co")).status_code == 404
    assert (await c.get("/backlinks/other-site.com")).status_code == 200
    again = await c.post("/discovery/onboard", json={"url": "codigix.co"})  # can be onboarded again from scratch
    assert again.json()["status"] == "onboarded"


async def test_delete_refused_while_syncing(make_client, sf):
    from sqlalchemy import text
    c, _ = await onboarded(make_client)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE businesses SET status='syncing', sync_started_at=now()"))
    assert (await c.delete("/businesses/codigix.co")).status_code == 409
    assert await scalar(sf, "select count(*) from businesses") == 1


async def test_counters_match_tables_after_refresh(make_client, sf):
    p = FakeProvider(script=[many(5), many(8)])
    c, _ = await onboarded(make_client, [p])
    await age_business(sf)
    await c.post("/discovery/onboard", json={"url": "codigix.co"})
    row = (await scalar(sf, "select backlink_count from businesses"), await scalar(sf, "select referring_domain_count from businesses"))
    # provider rows carry no placement: unclassified, so not in the editorial backlink_count (see test_backlink_counting)
    assert row == (await scalar(sf, "select count(*) from backlink_records where placement in ('CONTENT','UNKNOWN') and not is_sitewide"),
                   await scalar(sf, "select count(*) from referring_domains")) == (0, 5)
    assert await scalar(sf, "select count(*) from backlink_records") == 8


async def test_list_businesses_counts_and_paginates(make_client):
    c, _ = await onboarded(make_client)
    await c.post("/discovery/onboard", json={"url": "other-site.com"})
    r = (await c.get("/businesses", params={"page_size": 1})).json()
    assert r["total_businesses"] == 2 and r["pagination"]["total_pages"] == 2 and len(r["items"]) == 1
    assert r["items"][0]["normalized_domain"] == "other-site.com" and "backlink_count" in r["items"][0]


async def test_slow_onboarding_does_not_block_other_routes(make_client):
    """A provider taking 1.5 s must not stall other requests: they are served while it is still in flight."""
    import asyncio
    import time
    c, _ = await onboarded(make_client)
    slow = FakeProvider(script=[ProviderResult(backlinks=many(3), received=3)], delay=1.5)
    c2 = make_client([slow])
    first = asyncio.create_task(c2.post("/discovery/onboard", json={"url": "slow-site.com"}))
    await asyncio.sleep(0.2)  # the slow request is now waiting inside the provider
    t0 = time.perf_counter()
    r = await asyncio.gather(c.get("/businesses"), c.get("/backlinks/codigix.co"), c.get("/backlinks/codigix.co/referring-domains"),
                             c.post("/discovery/pipeline/codigix.co/pause"))
    fast = time.perf_counter() - t0
    assert [x.status_code for x in r] == [200, 200, 200, 200]
    assert not first.done() and fast < 1.0  # answered while the slow onboarding was still running
    assert (await first).status_code == 200
