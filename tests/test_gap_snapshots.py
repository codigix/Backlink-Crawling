"""Backlink-gap snapshots: GET never builds one; the worker does, under a lease, atomically; every relevant change invalidates it."""
import asyncio

import pytest
from sqlalchemy import text

from app.repositories import backlink_repository
from app.schemas.competitor import GapPage
from app.services import competitor_service, gap_snapshot
from tests.conftest import scalar, settings
from tests.test_competitors import (FakeProvider, build_gaps, comp_c, make_due, mk_business, own_link, row, run_sync)

GAP = "/businesses/codigix.co/backlink-gap"

def st(**kw):
    return settings(**{"GAP_DEBOUNCE_SECONDS": 0, "GAP_CACHE_SECONDS": 0, **kw})


@pytest.fixture
async def env(sf, make_client):
    c = make_client([FakeProvider()], page_size=10)
    bid = await mk_business(sf)
    await comp_c(c, sf, ("compa.com",))
    await run_sync(sf, FakeProvider({"compa.com": [row("https://x1.org/a", "https://compa.com/"), row("https://x2.org/a", "https://compa.com/")]}))
    return sf, c, bid


async def rows_revisions(sf):
    async with sf() as s:
        return [r[0] for r in (await s.execute(text("SELECT DISTINCT revision FROM business_gap_rows ORDER BY 1")))]


async def test_get_without_snapshot_is_pending_not_zero_and_builds_nothing(env):
    sf, c, bid = env
    await sf_clear(sf)
    j = (await c.get(GAP)).json()
    assert j["snapshot"]["status"] == "pending" and j["snapshot"]["rebuild_pending"] is True
    assert j["items"] == [] and j["data_complete"] is False
    assert any("not been calculated" in n for n in j["notes"])
    assert await scalar(sf, "SELECT count(*) FROM business_gap_rows") == 0  # the GET built nothing
    assert await scalar(sf, "SELECT count(*) FROM business_gap_snapshots WHERE rebuild_requested_at IS NOT NULL AND revision = 0") == 1  # ...but queued it
    assert (await c.get(GAP)).status_code == 200  # repeated GET: still pending, still no build, no error


async def sf_clear(sf):
    async with sf() as s, s.begin():
        await s.execute(text("DELETE FROM business_gap_rows"))
        await s.execute(text("DELETE FROM business_gap_snapshots"))


async def test_worker_builds_then_get_is_ready_with_metadata(env):
    sf, c, bid = env
    assert await build_gaps(sf) == 1
    j = (await c.get(GAP)).json()
    assert j["snapshot"]["status"] == "ready" and j["snapshot"]["rebuild_pending"] is False and j["snapshot"]["computed_at"]
    assert [i["referring_domain"] for i in j["items"]] == ["x1.org", "x2.org"] and j["pagination"]["total"] == 2
    assert (await c.get(GAP, params={"competitor": "compa.com"})).json()["snapshot"]["status"] == "live"


async def test_stale_snapshot_is_served_without_waiting_and_flagged(env):
    sf, c, bid = env
    await build_gaps(sf)
    before = await scalar(sf, "SELECT revision FROM business_gap_snapshots")
    await own_link(sf, bid, "x1.org")  # a business link arrives: x1.org stops being an opportunity
    j = (await c.get(GAP)).json()
    assert j["snapshot"]["status"] == "stale" and j["snapshot"]["rebuild_pending"] is True and j["snapshot"]["rebuild_requested_at"]
    assert [i["referring_domain"] for i in j["items"]] == ["x1.org", "x2.org"]  # the last complete snapshot, not a rebuild
    assert await scalar(sf, "SELECT revision FROM business_gap_snapshots") == before  # GET rebuilt nothing
    await build_gaps(sf)
    j = (await c.get(GAP)).json()
    assert j["snapshot"]["status"] == "ready" and [i["referring_domain"] for i in j["items"]] == ["x2.org"]
    assert await rows_revisions(sf) == [before + 1]  # old revision removed only after the new one is active


async def test_failed_rebuild_keeps_the_last_valid_snapshot(env, monkeypatch):
    sf, c, bid = env
    await build_gaps(sf)
    await own_link(sf, bid, "x1.org")
    monkeypatch.setattr(gap_snapshot, "NOT_OWN", "crd.no_such_column = 1")  # the build's SQL fails inside its transaction
    assert await gap_snapshot.run_due(sf, st(), "w") == 1
    m = (await c.get(GAP)).json()
    assert m["snapshot"]["status"] == "stale" and m["snapshot"]["last_rebuild_error"]
    assert [i["referring_domain"] for i in m["items"]] == ["x1.org", "x2.org"]  # still readable
    assert await rows_revisions(sf) == [1]  # nothing partial was left behind
    assert await scalar(sf, "SELECT fail_count FROM business_gap_snapshots") == 1
    assert await scalar(sf, "SELECT next_attempt_at > now() FROM business_gap_snapshots") is True  # backoff
    assert await gap_snapshot.run_due(sf, st(), "w") == 0  # not retried before the backoff ends
    monkeypatch.undo()
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_gap_snapshots SET next_attempt_at = NULL"))
    assert await build_gaps(sf) == 1
    assert (await c.get(GAP)).json()["snapshot"]["status"] == "ready"
    assert await scalar(sf, "SELECT fail_count FROM business_gap_snapshots") == 0


async def test_failed_validation_never_activates_a_partial_snapshot(env, monkeypatch):
    sf, c, bid = env
    await build_gaps(sf)
    await own_link(sf, bid, "x2.org")

    async def broken(sf_, job):
        async with sf_() as s, s.begin():
            await s.execute(text("INSERT INTO business_gap_rows (business_id, revision, rank, source_domain, competitors_count, competitor_ids, backlinks_count, "
                                 "follow_count, nofollow_count, sponsored_count, ugc_count, unknown_count) VALUES (:b, 2, 5, 'x', 1, '{1}', 1, 1, 0, 0, 0, 0)"), {"b": bid})
            raise RuntimeError("crash mid-build")  # the whole transaction, including the half-written revision, rolls back
    monkeypatch.setattr(gap_snapshot, "build", broken)
    assert await gap_snapshot.run_due(sf, st(), "w") == 1
    assert await rows_revisions(sf) == [1]
    assert (await scalar(sf, "SELECT revision FROM business_gap_snapshots")) == 1


async def test_only_one_worker_claims_a_snapshot_and_a_dead_lease_is_reclaimed(env):
    sf, c, bid = env
    got = await asyncio.gather(*[gap_snapshot.claim_due(sf, st(), f"w{i}") for i in range(6)])
    assert len([g for g in got if g]) == 1  # concurrent claimers: exactly one wins
    assert await gap_snapshot.claim_due(sf, st(), "late") is None  # leased
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_gap_snapshots SET lease_expires_at = now() - interval '1 second'"))  # the worker died
    job = await gap_snapshot.claim_due(sf, st(), "rescuer")
    assert job["business_id"] == bid
    await gap_snapshot.build(sf, job)
    assert (await c.get(GAP)).json()["snapshot"]["status"] == "ready"


async def test_debounce_waits_for_a_quiet_period_but_first_build_is_immediate(env):
    sf, c, bid = env
    slow = st(GAP_DEBOUNCE_SECONDS=300, GAP_MAX_WAIT_SECONDS=3600)
    assert await gap_snapshot.run_due(sf, slow, "w") == 1  # never built: no waiting
    await own_link(sf, bid, "x1.org")
    assert await gap_snapshot.run_due(sf, slow, "w") == 0  # changed a moment ago: the rebuild waits for quiet
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_gap_snapshots SET marked_at = now() - interval '301 seconds'"))
    assert await gap_snapshot.run_due(sf, slow, "w") == 1


async def revision_state(sf):
    async with sf() as s:
        return (await s.execute(text("SELECT source_revision, built_source_revision FROM business_gap_snapshots"))).one()


async def test_invalidation_events(env):
    sf, c, bid = env
    await build_gaps(sf)

    async def stale():
        r = await revision_state(sf)
        return r.built_source_revision < r.source_revision

    assert not await stale()
    # business: links refreshed (new / changed), through the real repository path
    async with sf() as s, s.begin():
        await backlink_repository.refresh_aggregates(s, bid, __import__("datetime").datetime.now(__import__("datetime").UTC))
    assert await stale()
    await build_gaps(sf)
    # business: a stored link turns lost WITHOUT any counter changing
    await own_link(sf, bid, "x1.org", status="lost")
    await build_gaps(sf)
    assert [i["referring_domain"] for i in (await c.get(GAP)).json()["items"]] == ["x1.org", "x2.org"]  # lost = not linked: still an opportunity
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE backlink_records SET status = 'active' WHERE source_domain = 'x1.org'"))
        await gap_snapshot.mark(s, bid)
    assert await stale()
    await build_gaps(sf)
    assert [i["referring_domain"] for i in (await c.get(GAP)).json()["items"]] == ["x2.org"]  # x1.org is now linked
    # competitor data refresh
    await make_due(sf)
    await run_sync(sf, FakeProvider({"compa.com": [row("https://x2.org/a", "https://compa.com/"), row("https://x3.org/a", "https://compa.com/")]}))
    assert await stale()
    await build_gaps(sf)
    assert sorted(i["referring_domain"] for i in (await c.get(GAP)).json()["items"]) == ["x2.org", "x3.org"]
    # competitor relationship added, then deleted
    await comp_c(c, sf, ("compb.com",))
    assert await stale()
    await build_gaps(sf)
    assert not await stale()
    assert (await c.delete("/businesses/codigix.co/competitors/compb.com")).status_code == 200
    assert await stale()
    await build_gaps(sf)
    assert not await stale()


async def test_unrelated_competitor_does_not_invalidate_other_businesses(sf, make_client):
    c = make_client([FakeProvider()], page_size=10)
    b1 = await mk_business(sf)
    b2 = await mk_business(sf, "other.com")
    await comp_c(c, sf, ("compa.com",))
    await comp_c(c, sf, ("compz.com",), biz="other.com")
    await run_sync(sf, FakeProvider({"compa.com": [row("https://x1.org/a", "https://compa.com/")], "compz.com": [row("https://z.org/a", "https://compz.com/")]}))
    await build_gaps(sf)
    async with sf() as s:
        before = {r.business_id: r.source_revision for r in await s.execute(text("SELECT business_id, source_revision FROM business_gap_snapshots"))}
    await make_due(sf, "compz.com")
    await run_sync(sf, FakeProvider({"compz.com": [row("https://z.org/a", "https://compz.com/"), row("https://z2.org/a", "https://compz.com/")]}))
    async with sf() as s:
        after = {r.business_id: r.source_revision for r in await s.execute(text("SELECT business_id, source_revision FROM business_gap_snapshots"))}
    assert after[b1] == before[b1] and after[b2] > before[b2]


async def test_response_json_matches_the_schema_exactly(env):
    sf, c, bid = env
    await build_gaps(sf)
    for params in ({}, {"competitor": "compa.com"}, {"limit": 1, "offset": 1}, {"offset": 50}):
        r = await c.get(GAP, params=params)
        assert r.headers["content-type"].startswith("application/json")
        assert GapPage.model_validate(r.json()).model_dump(mode="json") == r.json()  # round-trips: no malformed date, type or null
    assert "snapshot" in (await c.get("/openapi.json")).json()["components"]["schemas"]["GapPage"]["properties"]  # docs keep the model


async def test_ten_concurrent_gets_are_identical_and_never_build(env):
    sf, c, bid = env
    await build_gaps(sf)
    await own_link(sf, bid, "x1.org")  # stale on purpose: concurrent GETs must all return the same last snapshot
    rs = await asyncio.gather(*[c.get(GAP) for _ in range(10)])
    assert {r.status_code for r in rs} == {200} and len({str(r.json()["items"]) for r in rs}) == 1 and {r.json()["snapshot"]["status"] for r in rs} == {"stale"}
    assert await scalar(sf, "SELECT revision FROM business_gap_snapshots") == 1


async def test_business_with_no_competitors_is_not_pending(sf, make_client):
    c = make_client([FakeProvider()], page_size=10)
    await mk_business(sf)
    j = (await c.get(GAP)).json()
    assert j["items"] == [] and j["competitors"] == [] and j["snapshot"] is None  # nothing to compare: answered directly, no snapshot involved


async def test_large_responses_are_gzipped_only_for_clients_that_accept_it(env):
    sf, c, bid = env
    await build_gaps(sf)
    plain = await c.get(GAP, headers={"Accept-Encoding": "identity"})
    assert "content-encoding" not in plain.headers
    # a body over the 1 KB threshold: many opportunities
    async with sf() as s, s.begin():
        await s.execute(text("""INSERT INTO competitor_referring_domains SELECT 1, 'bulk' || g || '.org', 1, 1, 0, 0, 0, 0, 1, 1, 1, now(), now(), now(), NULL, 5
            FROM generate_series(1, 60) g"""))
    await build_gaps(sf)
    plain = await c.get(GAP, headers={"Accept-Encoding": "identity"})
    zipped = await c.get(GAP, headers={"Accept-Encoding": "gzip"})
    assert zipped.headers["content-encoding"] == "gzip" and zipped.num_bytes_downloaded < plain.num_bytes_downloaded / 2  # httpx decodes transparently; compare the bytes on the wire
    assert zipped.json()["items"] == plain.json()["items"] and len(plain.json()["items"]) == 62
