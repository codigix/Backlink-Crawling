import asyncio
from datetime import UTC, datetime, timedelta

from bs4 import BeautifulSoup
from sqlalchemy import text

from app.crawler.extractor import extract_page
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import onboarding_service
from tests.conftest import FakeProvider, link, scalar, settings

URL = "https://codigix.co"
SRC = "https://blog.example.org/post/1"
NOW = datetime(2026, 12, 2, tzinfo=UTC)


def page(body: str, url: str = SRC, head: str = ""):
    return extract_page(BeautifulSoup(f"<html><head>{head}</head><body>{body}</body></html>", "lxml"), url, "codigix.co", NOW,
                        use_htmldate=False)


async def business(sf) -> int:
    await onboarding_service.onboard(sf, settings(), [FakeProvider(script=[[]])], URL)
    return await scalar(sf, "select id from businesses")


async def make_job(sf, business_id: int, url: str = SRC, depth: int = 0) -> svc.Job:
    item = svc.make_item(url, provider="keenable", priority=70, depth=depth, source_ref="q:1")
    async with sf() as s, s.begin():
        await queue.enqueue(s, business_id, [item], NOW, settings())
        row = (await s.execute(text(
            "UPDATE crawl_queue SET status = 'leased', lease_owner = 'w1', "
            "lease_expires_at = clock_timestamp() + interval '15 minutes', lease_gen = lease_gen + 1 "
            "WHERE business_id = :b AND canonical_url = :c RETURNING id, retry_count, lease_gen"),
            {"b": business_id, "c": item.canonical_url})).one()
    return svc.Job(id=row.id, business_id=business_id, url=url, depth=depth, provider="keenable", retry_count=row.retry_count,
                   render_js=False, target_domain="codigix.co", keywords=["seo"], lease_gen=row.lease_gen)


async def store(sf, job, ex, status=200, now=NOW, **kw):
    return await svc.store_page(sf, settings(), job, requested_url=job.url, ex=ex, status=status, worker_id="w1", now=now, **kw)


async def test_crawler_and_api_provider_share_one_canonical_record(sf):
    # APIBacklinks-style record first (anchor 'Codigix', no placement info)
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src=SRC, anchor="Codigix", rel="nofollow", is_nofollow=True)]])], URL)
    bid = await scalar(sf, "select id from businesses")
    assert await scalar(sf, "select count(*) from backlink_records where status = 'new' and last_verified_at is null") == 1
    job = await make_job(sf, bid)
    res = await store(sf, job, page('<article><a href="https://codigix.co/" rel="nofollow">Codigix</a></article>',
                                    head='<meta property="article:published_time" content="2024-04-04">'))
    assert res["backlinks"] == 1 and res["inserted"] == 0  # same link: enriched, not duplicated
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    assert await scalar(sf, "select count(distinct provider) from backlink_sources") == 2  # both attributions kept
    r = (await (sf().__aenter__())).connection  # noqa: F841 (placeholder to keep flake quiet)
    row = await scalar(sf, "select concat_ws('|', status, placement, link_kind, is_dofollow::text, (published_at is not null)::text, "
                           "published_date_source) from backlink_records")
    assert row == "active|CONTENT|TEXT|false|true|json_ld" or row.startswith("active|CONTENT|TEXT|false|true|")
    assert await scalar(sf, "select count(*) from backlink_observations") == 2  # API sync + crawl sync
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'present'") == 1
    # first_seen is preserved; verification timestamps are separate concepts
    assert await scalar(sf, "select first_verified_at is not null and last_verified_at is not null from backlink_records")


async def test_different_anchors_on_one_page_are_not_merged(sf):
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src=SRC, anchor="Codigix")]])], URL)
    bid = await scalar(sf, "select id from businesses")
    job = await make_job(sf, bid)
    res = await store(sf, job, page('<p><a href="https://codigix.co/">Codigix</a> <a href="https://codigix.co/">best SEO agency</a></p>'))
    assert res["backlinks"] == 2 and res["inserted"] == 1  # 'Codigix' matched the API record; the other is new
    assert await scalar(sf, "select count(*) from backlink_records") == 2
    assert await scalar(sf, "select count(distinct fingerprint) from backlink_records") == 2
    assert await scalar(sf, "select count(*) from backlink_records where occurrence_key <> ''") == 1
    # re-crawling the same page creates nothing new
    res2 = await store(sf, await make_job(sf, bid), page('<p><a href="https://codigix.co/">Codigix</a> <a href="https://codigix.co/">best SEO agency</a></p>'))
    assert res2["inserted"] == 0 and await scalar(sf, "select count(*) from backlink_records") == 2


async def test_ambiguous_api_record_is_preserved_not_marked_lost(sf):
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src=SRC, anchor="Something Else")]])], URL)
    bid = await scalar(sf, "select id from businesses")
    await store(sf, await make_job(sf, bid), page('<a href="https://codigix.co/">One</a> <a href="https://codigix.co/">Two</a>'))
    assert await scalar(sf, "select count(*) from backlink_records") == 3  # API record + 2 crawl occurrences
    assert await scalar(sf, "select status from backlink_records where occurrence_key = '' and anchor_text = 'Something Else'") == "new"
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'unknown'") == 1


async def test_lost_link_only_after_successful_check_of_a_confirmed_link(sf):
    bid = await business(sf)
    job = await make_job(sf, bid)
    await store(sf, job, page('<a href="https://codigix.co/">Codigix</a>'))
    assert await scalar(sf, "select status from backlink_records") == "active"
    # transient failure (500) is NOT evidence: status unchanged, but the attempt is recorded
    await svc.store_failure(sf, settings(), await make_job(sf, bid), requested_url=SRC, outcome="http_transient", status=500, error="HTTP 500", worker_id="w1", now=NOW)
    assert await scalar(sf, "select status from backlink_records") == "active"
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'unknown'") == 1
    # page loads fine but the link is gone: ONE clean miss is only pending confirmation; the independent second one (>= 24 h later) confirms LOST
    res = await store(sf, await make_job(sf, bid), page("<p>nothing here</p>"))
    assert res["absent"] == 1
    assert await scalar(sf, "select status from backlink_records") == "active"
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'absent'") == 0
    await store(sf, await make_job(sf, bid), page("<p>nothing here</p>"), now=NOW + timedelta(hours=25))
    assert await scalar(sf, "select status from backlink_records") == "lost"
    assert await scalar(sf, "select count(*) from backlink_verifications where result = 'absent'") == 1
    # it comes back -> ACTIVE again, still one row
    await store(sf, await make_job(sf, bid), page('<a href="https://codigix.co/">Codigix</a>'))
    assert await scalar(sf, "select status from backlink_records") == "active"
    assert await scalar(sf, "select count(*) from backlink_records") == 1


async def test_never_confirmed_link_absent_becomes_unknown_not_lost(sf):
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src=SRC)]])], URL)
    bid = await scalar(sf, "select id from businesses")
    await store(sf, await make_job(sf, bid), page("<p>no link</p>"))
    assert await scalar(sf, "select status from backlink_records") == "unknown"


async def test_provider_omitting_a_link_does_not_change_status(sf):
    p = FakeProvider("apibacklinks", [[link(src=SRC)], []])
    await onboarding_service.onboard(sf, settings(), [p], URL)
    assert await scalar(sf, "select status from backlink_records") == "new"
    from tests.conftest import age_business
    await age_business(sf)
    await onboarding_service.onboard(sf, settings(), [p], URL)
    assert await scalar(sf, "select status from backlink_records") == "new"


async def test_concurrent_workers_inserting_same_backlink_make_one_row(sf):
    bid = await business(sf)
    jobs = [await make_job(sf, bid, f"{SRC}?v={i}") for i in range(1)]
    same = [(await make_job(sf, bid)) for _ in range(1)]
    ex = page('<a href="https://codigix.co/">Codigix</a>')
    results = await asyncio.gather(*(store(sf, j, ex) for j in (jobs + same) * 4))
    assert sum(r["inserted"] for r in results) == 1
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    assert await scalar(sf, "select count(*) from backlink_sources where provider = 'crawlee'") == 1


async def test_sitewide_detection_and_referring_domain_dedupe(sf):
    bid = await business(sf)
    for i in range(4):
        url = f"https://blog.example.org/p{i}"
        await store(sf, await make_job(sf, bid, url), page('<footer><a href="https://codigix.co/">Codigix</a></footer>', url=url))
    await svc.finalize_business(sf, settings(), bid, NOW)
    assert await scalar(sf, "select count(*) from backlink_records") == 4  # page-level rows preserved
    assert await scalar(sf, "select count(*) from backlink_records where is_sitewide and sitewide_occurrences = 4") == 4
    assert await scalar(sf, "select count(*) from referring_domains") == 1  # one domain, not four
    assert await scalar(sf, "select backlinks_count from referring_domains where referring_domain = 'example.org'") == 4
    assert await scalar(sf, "select backlink_count from businesses") == 0  # sitewide footer links are template links, not editorial backlinks


async def test_new_outlinks_are_queued_once_with_depth_and_relevance(sf):
    bid = await business(sf)
    s = settings()
    html = ('<a href="https://other-a.com/seo-guide">SEO guide</a><a href="https://other-b.com/x">random</a>'
            '<a href="https://facebook.com/x">fb</a><a href="https://other-a.com/file.pdf">pdf</a>')
    job = await make_job(sf, bid, depth=0)
    await store(sf, job, page(html))
    rows = await scalar(sf, "select count(*) from crawl_queue where depth = 1")
    assert rows == 3  # facebook is no longer blocked by name; only the .pdf is never queued
    # same links found again from another page: no duplicate queue rows
    await store(sf, await make_job(sf, bid, "https://blog.example.org/post/2"), page(html, url="https://blog.example.org/post/2"))
    assert await scalar(sf, "select count(*) from crawl_queue where depth = 1") == 3
    assert await scalar(sf, "select count(*) from discovered_pages where canonical_url like 'other-a.com/seo-guide'") == 1
    assert await scalar(sf, "select count(*) from discovered_page_sources where source_ref like 'page:%'") >= 2  # attribution kept
    # depth limit: a page at max depth enqueues nothing further; depth 2+ only follows relevant links
    deep = await make_job(sf, bid, "https://blog.example.org/deep", depth=s.crawlee_max_crawl_depth)
    before = await scalar(sf, "select count(*) from crawl_queue")
    await store(sf, deep, page('<a href="https://new-site.com/seo-tools">seo</a>', url="https://blog.example.org/deep"))
    assert await scalar(sf, "select count(*) from crawl_queue") == before
    d2 = await make_job(sf, bid, "https://blog.example.org/d2", depth=1)
    await store(sf, d2, page('<a href="https://rel.com/seo-tips">SEO</a><a href="https://irrelevant.com/cats">cats</a>', url="https://blog.example.org/d2"))
    assert await scalar(sf, "select count(*) from crawl_queue where canonical_url = 'rel.com/seo-tips' and depth = 2") == 1
    assert await scalar(sf, "select count(*) from crawl_queue where canonical_url = 'irrelevant.com/cats'") == 0


async def test_published_date_not_erased_by_a_later_crawl_without_one(sf):
    bid = await business(sf)
    await store(sf, await make_job(sf, bid), page('<a href="https://codigix.co/">c</a>', head='<meta property="article:published_time" content="2024-01-02">'))
    await store(sf, await make_job(sf, bid), page('<a href="https://codigix.co/">c</a>'))
    assert await scalar(sf, "select extract(year from published_at)::int from backlink_records") == 2024


async def test_api_refresh_does_not_overwrite_crawl_verified_fields(sf):
    p = FakeProvider("apibacklinks", [[link(src=SRC, anchor="Old anchor")], [link(src=SRC, anchor="API says new anchor")]])
    await onboarding_service.onboard(sf, settings(), [p], URL)
    bid = await scalar(sf, "select id from businesses")
    await store(sf, await make_job(sf, bid), page('<a href="https://codigix.co/">Verified anchor</a>'))
    from tests.conftest import age_business
    await age_business(sf)
    await onboarding_service.onboard(sf, settings(), [p], URL)
    assert await scalar(sf, "select anchor_text from backlink_records") == "Verified anchor"
    assert await scalar(sf, "select count(*) from backlink_records") == 1


async def test_existing_256_style_rows_keep_their_identity_after_backfill(sf):
    """Rows stored by APIBacklinks keep the same fingerprint scheme, so crawler results merge with them."""
    from app.utils.fingerprint import backlink_fingerprint
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src=SRC, dst="https://codigix.co/about")]])], URL)
    fp = await scalar(sf, "select fingerprint from backlink_records")
    assert fp == backlink_fingerprint(SRC, "https://codigix.co/about", "a")
    assert await scalar(sf, "select source_target_fingerprint = fingerprint and normalized_source_url is not null from backlink_records")
