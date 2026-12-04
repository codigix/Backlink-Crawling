"""Stale-worker fencing: a worker whose lease was recovered and re-granted must not change the job or persist results."""
import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from bs4 import BeautifulSoup
from sqlalchemy import text

from app.crawler.extractor import extract_page
from app.crawler.runner import BatchRunner
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import onboarding_service, scheduler
from tests.conftest import FakeProvider, scalar, settings

SRC = "https://blog.example.org/post/1"
OTHER = "https://other.example.net/p"
LINKED = '<a href="https://codigix.co/">Codigix</a>'


def _now() -> datetime:
    return datetime.now(UTC)


def ex_for(body: str, url: str):
    return extract_page(BeautifulSoup(f"<html><body>{body}</body></html>", "lxml"), url, "codigix.co", _now(), use_htmldate=False)


async def setup(sf, urls=(SRC,)) -> int:
    await onboarding_service.onboard(sf, settings(), [FakeProvider(script=[[]])], "https://codigix.co")
    bid = await scalar(sf, "select id from businesses")
    items = [svc.make_item(u, provider="keenable", priority=70, depth=0, source_ref="q:1") for u in urls]
    async with sf() as s, s.begin():
        await queue.enqueue(s, bid, items, _now(), settings())
    return bid


async def lease(sf, worker, now=None, st=None) -> list[svc.Job]:
    async with sf() as s, s.begin():
        rows = await queue.lease(s, worker, now or _now(), st or settings())
        return [svc.Job(id=r.id, business_id=r.business_id, url=r.url, depth=r.depth, provider=r.provider, retry_count=r.retry_count,
                        render_js=r.render_js, target_domain="codigix.co", keywords=[], lease_gen=r.lease_gen) for r in rows]


async def expire_leases(sf):
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET lease_expires_at = clock_timestamp() - interval '5 seconds' "
                             "WHERE status IN ('leased','running')"))


async def expire_and_recover(sf, now=None):
    t = now or _now()
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET lease_expires_at = clock_timestamp() - interval '5 seconds' "
                             "WHERE status IN ('leased','running')"))
        return await queue.recover_and_schedule(s, t, settings())


async def row(sf, where="true") -> str:
    return await scalar(sf, f"select concat_ws('|', status, coalesce(lease_owner,'-'), lease_gen, retry_count, coalesce(last_error,'-')) "
                            f"from crawl_queue where {where} order by id limit 1")


async def fail(sf, job, worker):
    return await svc.store_failure(sf, settings(), job, requested_url=job.url, outcome="http_transient", status=500, error="HTTP 500",
                                   worker_id=worker, now=_now())


async def store(sf, job, worker, body=LINKED):
    return await svc.store_page(sf, settings(), job, requested_url=job.url, ex=ex_for(body, job.url), status=200, worker_id=worker, now=_now())


async def reclaimed(sf, a="A", b="B"):
    """A leases, its lease expires, recovery runs, B leases the same row. -> (A's stale job, B's job)"""
    [ja] = await lease(sf, a)
    await expire_and_recover(sf)
    [jb] = await lease(sf, b)
    assert ja.id == jb.id and jb.lease_gen > ja.lease_gen
    return ja, jb


async def test_a_expired_lease_reclaimed_by_other_worker(sf):
    await setup(sf)
    ja, jb = await reclaimed(sf)
    before = await row(sf)
    assert before.startswith("leased|B|")
    assert await fail(sf, ja, "A") == "stale"
    assert await row(sf) == before  # B still owns it, untouched
    assert await scalar(sf, "select count(*) from crawl_attempts") == 0
    assert (await store(sf, jb, "B"))["backlinks"] == 1
    assert (await row(sf)).startswith("completed|-|")


async def test_b_stale_worker_cannot_persist_backlinks(sf):
    await setup(sf, (SRC, OTHER))
    jobs = {j.url: j for j in await lease(sf, "A")}
    assert (await store(sf, jobs[OTHER], "A"))["backlinks"] == 1  # a valid record from an unrelated page
    base = await scalar(sf, "select concat_ws('|', count(*), max(last_seen)) from backlink_records")
    await expire_and_recover(sf)  # only SRC is still leased
    [jb] = await lease(sf, "B")
    assert jb.url == SRC
    assert (await store(sf, jobs[SRC], "A")).get("stale")  # A wakes up with its old crawl
    assert await scalar(sf, "select concat_ws('|', count(*), max(last_seen)) from backlink_records") == base
    assert await scalar(sf, "select count(*) from backlink_observations") == 1
    assert await scalar(sf, "select count(*) from crawl_attempts where queue_id = :i", i=jb.id) == 0
    assert (await store(sf, jb, "B"))["backlinks"] == 1
    assert await scalar(sf, "select count(*) from backlink_records") == 2


async def test_c_same_worker_reacquires_with_new_token(sf):
    await setup(sf)
    [a1] = await lease(sf, "A")
    await expire_and_recover(sf)
    [a2] = await lease(sf, "A")
    assert a2.lease_gen > a1.lease_gen
    before = await row(sf)
    assert await fail(sf, a1, "A") == "stale"  # same worker id, old token
    assert await row(sf) == before
    assert (await store(sf, a2, "A"))["backlinks"] == 1  # the new token still works


async def test_d_stale_failure_retry_release_requeue_and_attempts_are_noops(sf):
    await setup(sf)
    ja, jb = await reclaimed(sf)
    before = await row(sf)
    later = _now() + timedelta(hours=1)
    runner = BatchRunner(sf, settings(), "A", None)
    async with sf() as s, s.begin():
        assert not await queue.defer(s, ja.id, later, worker_id="A", lease_gen=ja.lease_gen)
        assert not await queue.mark_running(s, ja.id, "A", later, settings(), lease_gen=ja.lease_gen)
        assert await queue.release_unfinished(s, "A", [ja.id], lease_gen={ja.id: ja.lease_gen}) == 0
        assert await queue.finish(s, ja.id, outcome="timeout", http_status=None, error="x", now=later, retry_count=0, settings=settings(),
                                  worker_id="A", lease_gen=ja.lease_gen) == "stale"
    await runner._requeue_for_js(ja)
    assert not await svc.record_attempt(sf, ja, worker_id="A", now=later, outcome="ok", status=200, audit={"page_state": "JS_RENDER_REQUIRED"})
    assert not await svc.record_interrupted(sf, ja, worker_id="A", now=later)
    assert await fail(sf, ja, "A") == "stale"
    assert await row(sf) == before
    assert await scalar(sf, "select count(*) from crawl_attempts") == 0
    assert await scalar(sf, "select render_js from crawl_queue") is False
    assert await fail(sf, jb, "B") == "retry_wait"  # the real owner still works


async def test_e_concurrent_completion_only_current_owner_commits(sf):
    await setup(sf)
    ja, jb = await reclaimed(sf)
    ra, rb = await asyncio.gather(store(sf, ja, "A"), store(sf, jb, "B"))
    assert ra.get("stale") and rb["backlinks"] == 1
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    assert await scalar(sf, "select count(*) from backlink_observations") == 1
    assert await scalar(sf, "select count(*) from crawl_attempts") == 1
    assert await scalar(sf, "select worker_id from crawl_attempts") == "B"
    assert (await row(sf)).startswith("completed|-|")


async def test_f_http_then_playwright_two_stage_still_works(sf):
    await setup(sf)
    [j1] = await lease(sf, "A")
    runner = BatchRunner(sf, settings(), "A", None)
    assert await svc.record_attempt(sf, j1, worker_id="A", now=_now(), outcome="ok", status=200, audit={"page_state": "JS_RENDER_REQUIRED"})
    await runner._requeue_for_js(j1)
    assert runner.stats["requeued_js"] == 1 and (await row(sf)).startswith("pending|-|")
    [j2] = await lease(sf, "A", _now() + timedelta(minutes=1))  # _requeue_for_js stamps the real clock
    assert j2.render_js and j2.lease_gen > j1.lease_gen
    assert (await store(sf, j2, "A"))["backlinks"] == 1
    assert await scalar(sf, "select count(*) from crawl_attempts") == 2


async def test_g_restart_recovery_and_scheduler_accounting_unchanged(sf):
    st = settings(SCHEDULER_ENABLED=True)
    await setup(sf)
    now = _now()
    await scheduler.tick(sf, st, now)
    [ja] = await lease(sf, "A", now, st)
    assert await expire_and_recover(sf, now + timedelta(minutes=1)) == (1, 0)  # worker restarted: the expired lease is recovered
    [jb] = await lease(sf, "B-after-restart", now + timedelta(minutes=1), st)
    turns = "select concat_ws('|', status, used_s) from execution_turns"
    t0 = await scalar(sf, turns)
    assert await fail(sf, ja, "A") == "stale"
    assert await scalar(sf, turns) == t0
    assert await scalar(sf, "select count(*) from execution_turns where status = 'active'") == 1
    assert (await store(sf, jb, "B-after-restart"))["backlinks"] == 1


async def test_h_expired_lease_rejected_before_recovery(sf):
    await setup(sf)
    [ja] = await lease(sf, "A")
    await expire_leases(sf)  # expired, NOT recovered yet
    before = await row(sf)
    assert before.startswith("leased|A|")
    later = _now() + timedelta(minutes=5)
    runner = BatchRunner(sf, settings(), "A", None)

    async with sf() as s, s.begin():
        assert not await queue.hold(s, ja.id, "A", ja.lease_gen)
        assert not await queue.mark_running(s, ja.id, "A", later, settings(), ja.lease_gen)
        assert not await queue.defer(s, ja.id, later, "A", ja.lease_gen)
        assert await queue.release_unfinished(s, "A", [ja.id], {ja.id: ja.lease_gen}) == 0
        assert await queue.finish(s, ja.id, outcome="ok", http_status=200, error=None, now=later, retry_count=0,
                                  settings=settings(), worker_id="A", lease_gen=ja.lease_gen) == "stale"

    assert (await store(sf, ja, "A")).get("stale") == 1
    assert await fail(sf, ja, "A") == "stale"
    assert not await svc.record_attempt(sf, ja, worker_id="A", now=later, outcome="ok", status=200, audit={"page_state": "JS_RENDER_REQUIRED"})
    assert not await svc.record_interrupted(sf, ja, worker_id="A", now=later)
    await runner._requeue_for_js(ja)
    await runner._defer(ja, later)
    assert runner.stats["stale"] == 2
    assert await row(sf) == before
    assert await scalar(sf, "select count(*) from crawl_attempts") == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 0
    assert await scalar(sf, "select count(*) from backlink_observations") == 0
    assert await scalar(sf, "select count(*) from backlink_verifications") == 0
    assert await scalar(sf, "select count(*) from sync_history where provider = 'crawlee'") == 0


async def test_i_missing_lease_gen_fails_closed(sf):
    await setup(sf)
    [ja] = await lease(sf, "A")
    before = await row(sf)
    unfenced = replace(ja, lease_gen=None)
    zero_token = replace(ja, lease_gen=0)
    later = _now() + timedelta(minutes=5)
    runner = BatchRunner(sf, settings(), "A", None)

    for bad_job in (unfenced, zero_token):
        async with sf() as s, s.begin():
            assert not await queue.hold(s, bad_job.id, "A", bad_job.lease_gen)  # type: ignore[arg-type]
            assert not await queue.mark_running(s, bad_job.id, "A", later, settings(), bad_job.lease_gen)  # type: ignore[arg-type]
            assert not await queue.defer(s, bad_job.id, later, "A", bad_job.lease_gen)  # type: ignore[arg-type]
            assert await queue.release_unfinished(s, "A", [bad_job.id], None) == 0  # type: ignore[arg-type]
            assert await queue.release_unfinished(s, "A", [bad_job.id], {bad_job.id: bad_job.lease_gen}) == 0  # type: ignore[dict-item]
            assert await queue.finish(s, bad_job.id, outcome="ok", http_status=200, error=None, now=later, retry_count=0,
                                      settings=settings(), worker_id="A", lease_gen=bad_job.lease_gen) == "stale"  # type: ignore[arg-type]

        assert (await store(sf, bad_job, "A")).get("stale") == 1
        assert await fail(sf, bad_job, "A") == "stale"
        assert not await svc.record_attempt(sf, bad_job, worker_id="A", now=later, outcome="ok", status=200,
                                            audit={"page_state": "JS_RENDER_REQUIRED"})
        assert not await svc.record_interrupted(sf, bad_job, worker_id="A", now=later)
        await runner._requeue_for_js(bad_job)
        await runner._defer(bad_job, later)

    assert runner.stats["stale"] == 4
    assert await row(sf) == before
    assert await scalar(sf, "select count(*) from crawl_attempts") == 0
    assert await scalar(sf, "select count(*) from backlink_records") == 0
    assert await scalar(sf, "select count(*) from backlink_observations") == 0
    assert await scalar(sf, "select count(*) from backlink_verifications") == 0
    assert await scalar(sf, "select count(*) from sync_history where provider = 'crawlee'") == 0


async def test_j_hold_evaluates_db_clock_after_row_lock_wait(sf):
    await setup(sf)
    st = settings(CRAWLEE_LEASE_SECONDS=1)
    [ja] = await lease(sf, "A", _now(), st)
    locked = asyncio.Event()
    release = asyncio.Event()

    async def locker():
        async with sf() as s, s.begin():
            await s.execute(text("SELECT id FROM crawl_queue WHERE id = :i FOR UPDATE"), {"i": ja.id})
            locked.set()
            await release.wait()

    t1 = asyncio.create_task(locker())
    await locked.wait()

    async def waiter():
        async with sf() as s, s.begin():
            return await queue.hold(s, ja.id, "A", ja.lease_gen)

    t2 = asyncio.create_task(waiter())
    await asyncio.sleep(1.3)  # lease expires while t2 is already inside its transaction waiting on the row lock
    release.set()
    await t1
    assert await t2 is False
