"""Real BatchRunner + real local HTTP server with a response slower than the lease: heartbeat renewal, exclusive takeover during the
request, drain-deadline fencing, and the boundary (fencing blocks DB writes; the HTTP request already on the wire still completes)."""
import asyncio
import time

import pytest
from sqlalchemy import text

from app.repositories import crawl_queue_repository as queue
from app.services import scheduler
from app.services.sync_service import utcnow
from tests.conftest import scalar
from tests.fakeweb import FakeWeb
from tests.test_crawler_e2e import LINK, cfg, html, setup
from tests.test_exclusive_priority import profile, real_rows, request

SLOW = 6.0  # seconds the server holds the response; the lease is 2 s


@pytest.fixture
async def slow_web(monkeypatch):
    w = FakeWeb().start()
    w.map_hosts(monkeypatch)
    orig = w.server.RequestHandlerClass.do_GET

    def slow_get(self):
        if (self.headers.get("Host") or "").startswith("slow-site.com"):
            time.sleep(SLOW)
        orig(self)

    w.server.RequestHandlerClass.do_GET = slow_get
    w.page("slow-site.com", "/", html(LINK))
    yield w
    w.stop()


def st(**kw):
    return cfg(SCHEDULER_ENABLED=True, SCHEDULER_MAX_ACTIVE_BUSINESSES=3, CRAWLEE_LEASE_SECONDS=2, CRAWLEE_REQUEST_TIMEOUT=15,
               CRAWLEE_RESPECT_ROBOTS_TXT=False, CRAWLEE_HOST_MIN_INTERVAL=0, **kw)


async def row(sf):
    async with sf() as s:
        return (await s.execute(text("SELECT status, lease_gen, lease_owner, retry_count, lease_expires_at FROM crawl_queue WHERE url LIKE '%slow-site.com%'"))).one()


async def test_heartbeat_renews_lease_through_a_response_slower_than_the_lease(sf, slow_web):
    c = st()
    worker, bid = await setup(sf, slow_web, [("slow-site.com", "/")], c)
    await scheduler.tick(sf, c)
    task = asyncio.create_task(worker.crawl_once())
    await asyncio.sleep(0.8)
    first = await row(sf)
    assert first.status == "leased"
    await asyncio.sleep(3.2)  # past the original 2 s expiry, response still pending
    mid = await row(sf)
    assert mid.status == "leased" and mid.lease_gen == first.lease_gen and mid.lease_owner == first.lease_owner  # same owner and generation
    assert mid.lease_expires_at > first.lease_expires_at  # the heartbeat moved it
    assert mid.lease_expires_at > utcnow()  # and it never lapsed
    stats = await task
    assert stats["pages"] == 1 and stats["stale"] == 0 and stats["released"] == 0
    assert (await row(sf)).status == "completed" and (await row(sf)).retry_count == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    assert len(slow_web.hits_for("slow-site.com")) == 1  # fetched once, not repeated after a lease lapse


async def test_exclusive_takeover_during_slow_request_fences_old_generation_and_blocks_its_write(sf, slow_web):
    c = st(SCHEDULER_DRAIN_SECONDS=2)
    worker, a = await setup(sf, slow_web, [("slow-site.com", "/")], c)
    await scheduler.tick(sf, c)
    task = asyncio.create_task(worker.crawl_once())
    await asyncio.sleep(0.8)  # request on the wire
    assert (await row(sf)).status == "leased"
    old_gen = (await row(sf)).lease_gen
    d = await real_rows(sf, "dd", n=1)
    await profile(sf, d)
    await request(sf, d, 50)
    await scheduler.tick(sf, c)  # D is the exclusive owner now: A drains
    turn_a = await scalar(sf, "select concat_ws('|', status, reason) from execution_turns where business_id = :b order by id desc limit 1", b=a)
    assert turn_a == "draining|EXCLUSIVE"
    assert await scalar(sf, "select count(*) from execution_turns where business_id = :b and status = 'active'", b=d) == 0  # A still in flight
    async with sf() as s, s.begin():  # nobody can take new work for A, and D may not start yet
        assert await queue.lease(s, "other", utcnow(), c) == []
    # drain window (2 s) passes while the request is still pending; then the tick fences the lease
    await asyncio.sleep(2.5)
    await scheduler.tick(sf, c)
    fenced = await row(sf)
    assert fenced.status == "pending" and fenced.lease_gen > old_gen and fenced.lease_owner is None and fenced.retry_count == 0
    await scheduler.tick(sf, c)  # quiescent now: D starts
    assert await scalar(sf, "select count(*) from execution_turns where business_id = :b and status = 'active'", b=d) == 1
    assert await scalar(sf, "select count(*) from execution_turns where business_id = :b and status = 'active'", b=a) == 0
    async with sf() as s, s.begin():
        got = await queue.lease(s, "other", utcnow(), c)
    assert {r.business_id for r in got} == {d}  # only the owner; A's pending row is not leased
    stats = await task  # the HTTP response finally arrives; the write is refused
    assert stats["stale"] >= 1 and stats["pages"] == 0
    assert await scalar(sf, "select count(*) from backlink_records where business_id = :b", b=a) == 0
    after = await row(sf)
    assert after.status == "pending" and after.lease_gen == fenced.lease_gen and after.retry_count == 0  # work preserved for resume, no attempt consumed
    assert len(slow_web.hits_for("slow-site.com")) == 1  # the request already on the wire completed once (boundary: it cannot be recalled)
