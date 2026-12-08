"""first_seen = evidence-backed link date (NULL = unknown); last_seen = last successful verification; created_at = detection."""
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy import text

from app.services import first_seen_history as fsh
from tests.conftest import FakeProvider, link, scalar, settings
from tests.test_crawl_ingest import NOW, SRC, business, make_job, page, store
from app.services import crawl_service as svc
from app.services import onboarding_service

fsh.SPACING = 0  # no politeness sleeps against the fake archive
DEST = "https://codigix.co/"
WITH = f'<p><a href="{DEST}">Codigix</a></p>'
WITHOUT = "<p>no link yet</p>"


def archive(versions: dict[str, str], cdx_status=200):
    """Fake Wayback: {timestamp: html}. Returns (client, fetched timestamps)."""
    fetched: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/cdx/search/cdx":
            rows = [["timestamp"]] + [[t] for t in sorted(versions)]
            return httpx.Response(cdx_status, content=json.dumps(rows) if versions else b"")
        ts = req.url.path.split("/web/")[1].split("id_/")[0]
        fetched.append(ts)
        return httpx.Response(200, text=versions[ts])
    return httpx.AsyncClient(transport=httpx.MockTransport(handler)), fetched


async def crawled(sf):
    bid = await business(sf)
    await store(sf, await make_job(sf, bid), page(WITH))
    return bid


async def run(sf, client):
    return await fsh.run_due(sf, settings(HISTORY_ENABLED=True), client)


async def fs(sf):
    return await scalar(sf, "select concat_ws('|', to_char(first_seen at time zone 'UTC', 'YYYY-MM-DD HH24:MI'), to_char(first_seen_after at time zone 'UTC', 'YYYY-MM-DD HH24:MI'), first_seen_source) from backlink_records")


async def test_crawl_never_sets_first_seen_and_unknown_stays_null(sf):  # 11, 5, 12 (detected_at = created_at)
    await crawled(sf)
    assert await scalar(sf, "select first_seen is null and first_seen_source is null and last_seen = :n and created_at is not null "
                            "from backlink_records".replace(":n", f"'{NOW.isoformat()}'")) is True


async def test_earliest_snapshot_has_link(sf):  # 1
    await crawled(sf)
    c, _ = archive({"20240105000000": WITH, "20250101000000": WITH})
    assert await run(sf, c) == 1
    assert await fs(sf) == "2024-01-05 00:00|wayback_earliest_snapshot"


async def test_link_absent_earlier_present_later_records_interval(sf):  # 2
    await crawled(sf)
    v = {f"2024{m:02d}01000000": (WITH if m >= 7 else WITHOUT) for m in range(1, 13)}
    c, fetched = archive(v)
    await run(sf, c)
    assert await fs(sf) == "2024-07-01 00:00|2024-06-01 00:00|wayback_interval"
    assert len(fetched) <= fsh.MAX_FETCHES


async def test_article_dated_months_before_link_is_not_the_link_date(sf):  # 3
    await crawled(sf)
    async with sf() as s, s.begin():  # the article date (JSON-LD style) is old; the link arrived later
        await s.execute(text("update backlink_records set published_at = '2023-01-01', published_date_source = 'json_ld'"))
    c, _ = archive({"20230101000000": WITHOUT, "20231001000000": WITH})
    await run(sf, c)
    assert (await fs(sf)).startswith("2023-10-01") and await scalar(sf, "select published_at::date::text from backlink_records") == "2023-01-01"


async def test_no_snapshots_or_error_or_never_linked_stay_null_and_are_cached(sf):  # 4
    await crawled(sf)
    c, _ = archive({})
    await run(sf, c)
    assert await scalar(sf, "select first_seen is null and history_next_check_at > now() + interval '20 days' from backlink_records")
    c2, fetched = archive({"20240101000000": WITH})
    assert await run(sf, c2) == 0 and not fetched  # cached: no repeat lookup before the retry time
    async with sf() as s, s.begin():
        await s.execute(text("update backlink_records set history_next_check_at = null"))
    await run(sf, archive({"20240101000000": WITH}, cdx_status=503)[0])  # archive down: unknown, retried soon
    assert await scalar(sf, "select first_seen is null and history_next_check_at < now() + interval '7 hours' from backlink_records")
    async with sf() as s, s.begin():
        await s.execute(text("update backlink_records set history_next_check_at = null"))
    await run(sf, archive({"20240101000000": WITHOUT, "20250101000000": WITHOUT})[0])  # archived, link never seen
    assert await scalar(sf, "select first_seen is null from backlink_records")


async def test_seed_submission_gives_no_date(sf):  # 5
    bid = await business(sf)
    job = await make_job(sf, bid)
    await store(sf, replace(job, provider="seed"), page(WITH))
    assert await scalar(sf, "select first_seen is null from backlink_records")


async def test_provider_supplied_date_is_kept_and_not_replaced_by_crawl(sf):  # 6, 7, 8
    when = datetime(2023, 3, 3, tzinfo=UTC)
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src=SRC, anchor="Codigix", first_seen=when)]])], "https://codigix.co")
    bid = await scalar(sf, "select id from businesses")
    assert await fs(sf) == "2023-03-03 00:00|provider"
    for _ in range(2):  # repeated crawls
        await store(sf, await make_job(sf, bid), page(WITH))
    assert await fs(sf) == "2023-03-03 00:00|provider"
    c, fetched = archive({"20200101000000": WITH})
    await run(sf, c)  # not eligible: first_seen already known
    assert await fs(sf) == "2023-03-03 00:00|provider" and not fetched


async def test_provider_row_without_date_is_null(sf):
    await onboarding_service.onboard(sf, settings(), [FakeProvider("apibacklinks", [[link(src=SRC, anchor="Codigix")]])], "https://codigix.co")
    assert await scalar(sf, "select first_seen is null from backlink_records")


async def test_earlier_evidence_wins_and_later_never_replaces(sf):
    await crawled(sf)
    await run(sf, archive({"20240101000000": WITH})[0])
    await run(sf, archive({"20230101000000": WITH})[0])  # row not eligible anymore
    assert (await fs(sf)).startswith("2024-01-01")


async def test_success_updates_last_seen_failure_does_not(sf):  # 9, 10
    bid = await crawled(sf)
    later = NOW + timedelta(days=3)
    res = await svc.store_page(sf, settings(), await make_job(sf, bid), requested_url=SRC, ex=page(WITH), status=200, worker_id="w1", now=later)
    assert res["backlinks"] == 1
    assert await scalar(sf, "select last_seen = :t from backlink_records".replace(":t", f"'{later.isoformat()}'"))
    after = later + timedelta(days=1)
    job = await make_job(sf, bid)
    await svc.store_failure(sf, settings(), job, requested_url=SRC, outcome="http_transient", status=500, error="boom", worker_id="w1", now=after)
    assert await scalar(sf, "select last_seen = :t and status = 'active' from backlink_records".replace(":t", f"'{later.isoformat()}'"))


async def test_existing_ingest_time_first_seen_is_cleared_but_detection_time_kept(sf):  # 12 (migration rule)
    await crawled(sf)
    async with sf() as s, s.begin():  # simulate a legacy row: first_seen = ingest time
        await s.execute(text("update backlink_records set first_seen = created_at - interval '1 second', first_seen_source = null"))
    before = await scalar(sf, "select created_at::text from backlink_records")
    async with sf() as s, s.begin():
        for _ in range(2):  # idempotent
            await s.execute(text("""UPDATE backlink_records SET first_seen = NULL WHERE first_seen_source IS NULL AND first_seen IS NOT NULL
                AND first_seen >= created_at - interval '5 minutes'"""))
    assert await scalar(sf, "select first_seen is null from backlink_records") and await scalar(sf, "select created_at::text from backlink_records") == before
