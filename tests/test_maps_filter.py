"""Google Maps / Business Profile pages are never backlink sources; every other Google host (Sites, Docs ...) stays allowed."""
import httpx
import pytest

from app.crawler.redirects import resolve_redirects
from app.repositories import backlink_repository as repo
from app.services import crawl_service as svc
from app.services.seed_service import parse_seed
from app.utils.gmb import is_maps_source
from tests.conftest import link, scalar, settings
from tests.test_crawl_ingest import NOW, business, make_job, page, store

PLACE = "https://www.google.com/maps/place/Kitchen+Canvas/@19.07,72.87,17z/data=!4m6"
MAPS = [
    PLACE, "https://google.com/maps/place/Kitchen+Canvas",  # 1 place
    "https://www.google.co.in/maps/place/Kitchen+Canvas", "https://maps.google.com/maps?q=kitchen+canvas", "https://maps.google.co.in/maps/place/x",
    "https://www.google.com/maps/search/kitchen+canvas", "https://www.google.com/maps/dir/a/b", "https://www.google.com/maps/@19.07,72.87,15z",  # 2 share-style / search / route
    "https://goo.gl/maps/AbC123",  # 3 short
    "https://g.page/kitchen-canvas", "https://g.page/r/AbC/review", "https://business.google.com/n/123/profile",  # 4 business profile
    PLACE + "?utm_source=x&hl=en&entry=ttu#frag", "HTTPS://WWW.GOOGLE.COM//maps//place//Foo/?gclid=1",  # 5 query / tracking / odd casing
]
ALLOWED = ["https://sites.google.com/view/kitchen-canvas-24112026/home", "https://docs.google.com/document/d/1/edit", "https://www.google.com/search?q=maps/place/x",
           "https://www.google.com/maps", "https://maps.google.com/", "https://example.com/maps/place/x", "https://google.com.evil.com/maps/place/x",
           "https://blog.example.org/post/1"]


@pytest.mark.parametrize("u", MAPS)
def test_maps_and_gmb_urls_are_matched(u):
    assert is_maps_source(u)


@pytest.mark.parametrize("u", ALLOWED)  # 7, 8
def test_google_sites_and_normal_urls_are_not_matched(u):
    assert not is_maps_source(u)


@pytest.mark.parametrize("u", MAPS)  # 9, + discovery (make_item is the one gate for search hits and page outlinks)
def test_seed_and_discovery_reject_maps(u):
    assert svc.url_rejection(u) == "excluded_gmb_link" and svc.make_item(u, provider="keenable", priority=1, depth=0, source_ref="q") is None
    with pytest.raises(ValueError):
        parse_seed(u)


def test_sites_and_normal_urls_still_enter_queue():
    for u in ALLOWED[:1] + ALLOWED[-1:]:
        assert svc.make_item(u, provider="seed", priority=1, depth=0, source_ref="seed") is not None


@pytest.mark.parametrize("start,hop", [("https://share.google/ID", "https://www.google.com/share.google?q=ID"), ("https://maps.app.goo.gl/P", None)])
async def test_redirect_resolving_to_maps_is_matched(start, hop):  # 6
    routes = {start: (302, hop or PLACE), **({hop: (301, PLACE)} if hop else {}), PLACE: (200, None)}
    h = lambda req: httpx.Response(routes[str(req.url)][0], headers={"location": routes[str(req.url)][1]} if routes[str(req.url)][1] else {})  # noqa: E731
    _, final, outcome = await resolve_redirects(start, settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True, CRAWLEE_RESPECT_ROBOTS_TXT=False),
                                                httpx.AsyncClient(transport=httpx.MockTransport(h)), frozenset())
    assert outcome == "resolved" and is_maps_source(final)


async def test_provider_and_repository_reject_maps_sources(sf):  # 10, 11
    bid = await business(sf)
    async with sf() as s, s.begin():
        sync_id = await scalar(sf, "select id from sync_history order by id limit 1")
        row = {"business_id": bid, "fingerprint": "f" * 64, "source_url": PLACE, "destination_url": "https://codigix.co/"}
        assert await repo.upsert_backlinks(s, [row], sync_id=sync_id, provider="fake", now=NOW) == (0, 0, 0)
        assert await repo.upsert_crawled_backlinks(s, [row], sync_id=sync_id, now=NOW) == ({}, 0, 0)
    assert await scalar(sf, "select count(*) from backlink_records") == 0


async def test_crawled_maps_page_stores_nothing_but_sites_page_does(sf):  # 12 + 'Maps business website link is not a backlink'
    bid = await business(sf)
    maps_html = '<p><a href="https://codigix.co/">Website</a></p>'
    job = await make_job(sf, bid)  # e.g. a redirect from a normal URL that lands on a Maps page
    res = await svc.store_page(sf, settings(), job, requested_url=job.url, ex=page(maps_html, url=PLACE), status=200, worker_id="w1", now=NOW)
    assert res["backlinks"] == 0 or await scalar(sf, "select count(*) from backlink_records") == 0
    sites = "https://sites.google.com/view/kitchen-canvas-24112026/home"
    await store(sf, await make_job(sf, bid, url=sites), page(maps_html, url=sites))
    assert await scalar(sf, "select count(*) from backlink_records where source_url = :u", u=sites) == 1
    assert await scalar(sf, "select count(*) from backlink_records") == 1
