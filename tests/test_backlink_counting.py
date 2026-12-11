"""Editorial backlink_count policy: CONTENT/UNKNOWN and not sitewide. Template (header/footer/nav/sidebar/sitewide) links and
unclassified (NULL placement) rows are stored and reported separately."""
from tests.conftest import FakeProvider, link, scalar, settings
from tests.test_crawl_ingest import NOW, URL, business, make_job, page, store
from app.services import crawl_service as svc
from app.services import onboarding_service

A = '<a href="https://codigix.co/">Codigix</a>'


async def crawl(sf, bid, n, html, host="blog.example.org"):
    url = f"https://{host}/p{n}"
    return await store(sf, await make_job(sf, bid, url), page(html, url=url))


async def counts(sf):
    from app.repositories import backlink_repository as repo
    async with sf() as s:
        return await repo.link_counts(s, await scalar(sf, "select id from businesses"))


async def test_only_editorial_links_count(sf):
    bid = await business(sf)
    await crawl(sf, bid, 1, f"<article>{A}</article>")           # CONTENT
    await crawl(sf, bid, 2, f"<footer>{A}</footer>", "two.org")   # FOOTER
    await crawl(sf, bid, 3, f"<aside>{A}</aside>", "three.org")   # SIDEBAR
    await crawl(sf, bid, 4, f"<header>{A}</header>", "four.org")  # HEADER
    await crawl(sf, bid, 5, f"<nav>{A}</nav>", "five.org")        # NAVIGATION
    await svc.finalize_business(sf, settings(), bid, NOW)
    rows = dict((await _placements(sf)))
    assert rows["CONTENT"] == 1 and rows["FOOTER"] == rows["SIDEBAR"] == rows["HEADER"] == rows["NAVIGATION"] == 1
    c = await counts(sf)
    assert c == {"backlink_count": 1, "total_link_count": 5, "sitewide_count": 4, "unclassified_count": 0}
    assert await scalar(sf, "select backlink_count from businesses") == 1


async def _placements(sf):
    from sqlalchemy import text
    async with sf() as s:
        return (await s.execute(text("select placement, count(*) from backlink_records group by 1"))).all()


async def test_sitewide_flag_excludes_even_a_content_placement_and_unknown_is_kept(sf):
    bid = await business(sf)
    for i in range(4):  # same footer credit on 4 pages -> sitewide
        await crawl(sf, bid, i, f"<footer>{A}</footer>")
    await crawl(sf, bid, 9, f"<div>{A}</div>", "plain.org")  # no semantic container
    await svc.finalize_business(sf, settings(), bid, NOW)
    from sqlalchemy import text
    async with sf() as s:
        un = (await s.execute(text("select placement, is_sitewide from backlink_records where source_domain = 'plain.org'"))).one()
    assert un.placement in ("UNKNOWN", "CONTENT") and not un.is_sitewide
    c = await counts(sf)
    assert c["backlink_count"] == 1 and c["total_link_count"] == 5 and c["sitewide_count"] == 4


async def test_null_placement_is_unclassified_not_counted_not_rewritten(sf):
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(), link(src="https://other.org/x")]])], URL)
    c = await counts(sf)
    assert c == {"backlink_count": 0, "total_link_count": 2, "sitewide_count": 0, "unclassified_count": 2}
    assert await scalar(sf, "select count(*) from backlink_records where placement is null") == 2  # untouched


async def test_recrawl_updates_stale_classification_and_count(sf):
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src="https://blog.example.org/p1")]])], URL)
    bid = await scalar(sf, "select id from businesses")
    assert (await counts(sf))["unclassified_count"] == 1
    await crawl(sf, bid, 1, f"<footer>{A}</footer>")             # crawl says: footer
    assert await scalar(sf, "select count(*) from backlink_records") == 1 and await scalar(sf, "select placement from backlink_records") == "FOOTER"
    await crawl(sf, bid, 1, f"<article>{A}</article>")           # page changed: now editorial content
    await svc.finalize_business(sf, settings(), bid, NOW)
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    assert await scalar(sf, "select placement from backlink_records") == "CONTENT"
    assert (await counts(sf))["backlink_count"] == 1 and await scalar(sf, "select backlink_count from businesses") == 1


async def test_api_total_matches_items_and_reports_all_counters(make_client, sf):
    from tests.test_api import onboarded
    c, _ = await onboarded(make_client, [FakeProvider(script=[[link(), link(src="https://other.org/x")]])])
    r = (await c.get("/backlinks/codigix.co")).json()
    assert r["pagination"]["total"] == len(r["items"]) == r["total_link_count"] == 2
    assert (r["backlink_count"], r["sitewide_count"], r["unclassified_count"]) == (0, 0, 2)


async def test_lost_and_unknown_links_are_not_counted(sf):
    from sqlalchemy import text
    bid = await business_with_links(sf)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE backlink_records SET status = 'lost' WHERE source_domain = 'two.org'"))
        await s.execute(text("UPDATE backlink_records SET status = 'unknown' WHERE source_domain = 'three.org'"))
    await svc.finalize_business(sf, settings(), bid, NOW)
    c = await counts(sf)
    assert c["backlink_count"] == 1 and c["total_link_count"] == 3  # history kept, only the active one counts
    assert await scalar(sf, "select backlink_count from businesses") == 1
    rd = {r[0]: (r[1], r[2]) for r in await _rows(sf, "select referring_domain, backlinks_count, dofollow_count from referring_domains")}
    assert rd == {"example.org": (1, 1), "two.org": (0, 0), "three.org": (0, 0)}
    assert await scalar(sf, "select count(*) from backlink_records") == 3  # nothing deleted


async def business_with_links(sf):
    bid = await business(sf)
    await crawl(sf, bid, 1, f"<article>{A}</article>")
    await crawl(sf, bid, 2, f"<article>{A}</article>", "two.org")
    await crawl(sf, bid, 3, f"<article>{A}</article>", "three.org")
    await svc.finalize_business(sf, settings(), bid, NOW)
    return bid


async def _rows(sf, sql):
    from sqlalchemy import text
    async with sf() as s:
        return (await s.execute(text(sql))).all()


async def test_dofollow_count_excludes_nofollow_sponsored_and_ugc(sf):
    bid = await business(sf)
    for i, rel in enumerate(["", "nofollow", "sponsored", "ugc", "nofollow sponsored", "noopener"]):
        await crawl(sf, bid, i, f'<article><a rel="{rel}" href="https://codigix.co/">Codigix</a></article>', f"d{i}.org")
    await svc.finalize_business(sf, settings(), bid, NOW)
    rd = {r[0]: (r[1], r[2]) for r in await _rows(sf, "select referring_domain, backlinks_count, dofollow_count from referring_domains")}
    assert rd == {"d0.org": (1, 1), "d1.org": (1, 0), "d2.org": (1, 0), "d3.org": (1, 0), "d4.org": (1, 0), "d5.org": (1, 1)}
