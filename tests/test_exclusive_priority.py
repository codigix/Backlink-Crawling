"""Exclusive admin priority: one owner, everybody else drains, safe handoff, bounded drain + fencing, lease renewal, atomic gates, resume.
Fake clock for scheduler ticks (T0); real clock only where a lease/heartbeat is timed."""
import asyncio
import multiprocessing
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app.crawler.runner import BatchRunner, DeferredError
from app.models import Business, CrawlQueue, PipelineState
from app.repositories import crawl_queue_repository as queue
from app.services import crawl_service as svc
from app.services import scheduler
from app.services.sync_service import utcnow
from tests.conftest import TEST_URL, scalar, settings
from tests.test_scheduler import H, T0, biz, turns

S = timedelta(seconds=1)


def cfg(cap=3, **kw):
    return settings(SCHEDULER_ENABLED=True, SCHEDULER_MAX_ACTIVE_BUSINESSES=cap, SCHEDULER_TURN_SECONDS=10800, SCHEDULER_DRAIN_SECONDS=kw.pop("drain", 120), **kw)


async def request(sf, bid, p, at=None):
    """What the admin endpoint stores (the endpoint itself is covered in test_admin_endpoint_*)."""
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO business_schedule (business_id) VALUES (:b) ON CONFLICT DO NOTHING"), {"b": bid})
        await s.execute(text("UPDATE business_schedule SET priority = :p, priority_set_at = :t, priority_done_at = NULL WHERE business_id = :b"),
                        {"b": bid, "p": p, "t": at or T0})


async def rows(sf, bid, n, domain=None, **kw):
    async with sf() as s, s.begin():
        for i in range(n):
            s.add(CrawlQueue(business_id=bid, url=f"https://{domain or f'h{bid}x{i}.org'}/p{i}", canonical_url=f"https://{domain or f'h{bid}x{i}.org'}/p{i}",
                             referring_domain=domain or f"h{bid}x{i}.org", provider="keenable", status=kw.get("status", "pending"),
                             next_crawl_at=kw.get("at", T0 - H), first_discovered_at=T0 - H))


async def profile(sf, bid):
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO business_profiles (business_id, version, profile_hash, profile, source, is_current) VALUES (:b, 1, 'h', '{}'::jsonb, 'llm', true)"), {"b": bid})


async def drop_rows(sf, bid):
    async with sf() as s, s.begin():
        await s.execute(text("DELETE FROM crawl_queue WHERE business_id = :b"), {"b": bid})


async def leased(sf, bid, expires=None):
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'leased', lease_owner = 'w', lease_gen = lease_gen + 1, lease_expires_at = :e "
                             "WHERE id = (SELECT min(id) FROM crawl_queue WHERE business_id = :b AND status = 'pending')"), {"b": bid, "e": expires or T0 + 5 * H})


async def release_leases(sf, bid):
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL WHERE business_id = :b AND status = 'leased'"), {"b": bid})


async def owners(sf):
    async with sf() as s:
        return (await s.execute(text("SELECT business_id FROM business_schedule WHERE exclusive_since IS NOT NULL"))).scalars().all()


async def status(sf, bid):
    async with sf() as s:
        return (await s.execute(text("SELECT status, reason, id, used_s FROM execution_turns WHERE business_id = :b ORDER BY id DESC LIMIT 1"), {"b": bid})).one_or_none()


async def lease_all(sf, c, now=T0):
    async with sf() as s, s.begin():
        return await queue.lease(s, "wk", now, c)


async def start_three(sf, c, n_rows=3):
    ids = [await biz(sf, x) for x in "abc"]
    for b in ids:
        await rows(sf, b, n_rows)
    await scheduler.tick(sf, c, T0)
    t = await turns(sf)
    assert {t[b].status for b in ids} == {"active"}
    return ids


# ---------- exclusivity at every capacity ----------

@pytest.mark.parametrize("cap", [1, 3, 10])
async def test_exclusive_priority_at_any_capacity_and_full_resume(sf, cap):
    c = cfg(cap=cap)
    ids = [await biz(sf, x) for x in "abc"]
    for b in ids:
        await rows(sf, b, 3)
    d = await biz(sf, "d")
    await rows(sf, d, 3)
    await scheduler.tick(sf, c, T0)
    assert {b for b, r in (await turns(sf)).items() if r.status == "active"} >= {ids[0]}
    await scheduler.tick(sf, c, T0 + 30 * S)  # accrue some budget on the running ones
    before = {b: await status(sf, b) for b in ids if await status(sf, b)}
    assert len(before) == min(cap, 3)
    first = [b for b in ids if await status(sf, b)][0]
    await leased(sf, first)  # one in-flight lease: the handoff must wait for it
    await request(sf, d, 10, T0 + 31 * S)
    out = await scheduler.tick(sf, c, T0 + 32 * S)
    assert await owners(sf) == [d] and out["exclusive"] == 1
    t = await turns(sf)
    for b in ids:
        if b in t:
            assert t[b].status in ("draining", "paused")
    assert d not in t or t[d].status != "active"  # D does not start while the old turn still has work in flight
    assert not any(r.business_id != d for r in await lease_all(sf, c, T0 + 33 * S))  # nobody but (later) D can lease
    await release_leases(sf, first)
    await scheduler.tick(sf, c, T0 + 40 * S)
    t = await turns(sf)
    assert t[d].status == "active" and all(t[b].status == "paused" for b in ids if b in t)
    got = await lease_all(sf, c, T0 + 41 * S)
    assert got and {r.business_id for r in got} == {d}  # D is the only business that can acquire crawl work
    # D finishes for real: nothing open, pipeline loop not running
    await drop_rows(sf, d)
    await scheduler.tick(sf, c, T0 + 50 * S)
    assert await owners(sf) == [] and await scalar(sf, "SELECT priority_done_at IS NOT NULL FROM business_schedule WHERE business_id = :b", b=d)
    for i in range(1, 4):
        await scheduler.tick(sf, c, T0 + (50 + 5 * i) * S)
    t = await turns(sf)
    assert sum(t[b].status == "active" for b in ids if b in t) == min(cap, 3) and d not in t  # automatic resumption up to capacity, D's turn completed
    for b, prev in before.items():  # same turn, budget kept, pending rows kept
        now = await status(sf, b)
        assert now.id == prev.id and now.used_s >= prev.used_s
        assert await scalar(sf, "SELECT count(*) FROM crawl_queue WHERE business_id = :b AND status = 'pending'", b=b) >= 2


async def test_old_workers_cannot_lease_or_start_while_draining(sf):
    c = cfg(cap=10)
    a, b, cc = await start_three(sf, c)
    d = await biz(sf, "d")
    await rows(sf, d, 2)
    await leased(sf, a)
    await request(sf, d, 5)
    await scheduler.tick(sf, c, T0 + 5 * S)
    t = await turns(sf)
    assert all(t[x].status == "draining" and t[x].reason == "EXCLUSIVE" for x in (a, b, cc))
    assert await lease_all(sf, c, T0 + 6 * S) == []  # nothing for A/B/C, D has no turn yet
    assert not await scheduler.is_active(sf, c, a)
    assert await scalar(sf, "SELECT count(*) FROM execution_turns WHERE business_id = :d", d=d) == 0
    await release_leases(sf, a)
    await scheduler.tick(sf, c, T0 + 10 * S)
    assert (await turns(sf))[d].status == "active"


# ---------- bounded drain, fencing ----------

async def test_drain_deadline_fences_inflight_lease_and_old_worker_is_stale(sf):
    c = cfg(cap=10, drain=60)
    ids = await start_three(sf, c)
    a = ids[0]
    d = await biz(sf, "d")
    await rows(sf, d, 1)
    await leased(sf, a, expires=T0 + 5 * H)
    gen = await scalar(sf, "SELECT lease_gen FROM crawl_queue WHERE business_id = :b AND status = 'leased'", b=a)
    qid = await scalar(sf, "SELECT id FROM crawl_queue WHERE business_id = :b AND status = 'leased'", b=a)
    await request(sf, d, 5)
    await scheduler.tick(sf, c, T0 + 10 * S)
    assert (await status(sf, a)).reason == "EXCLUSIVE"
    await scheduler.tick(sf, c, T0 + 40 * S)  # inside the drain window: still waiting
    assert (await turns(sf))[a].status == "draining"
    out = await scheduler.tick(sf, c, T0 + 80 * S)  # window over: fenced
    assert out["fenced"] == 1
    new_gen = await scalar(sf, "SELECT lease_gen FROM crawl_queue WHERE id = :i", i=qid)
    assert new_gen == gen + 1 and await scalar(sf, "SELECT status FROM crawl_queue WHERE id = :i", i=qid) == "pending"
    async with sf() as s, s.begin():
        assert await queue.hold(s, qid, "w", gen) is False  # the old worker cannot commit
    async with sf() as s, s.begin():
        assert await queue.renew(s, "w", {qid: gen}, c) == set()  # nor renew
    async with sf() as s, s.begin():
        r = await queue.finish(s, qid, outcome="ok", http_status=200, error=None, now=T0, retry_count=0, settings=c, worker_id="w", lease_gen=gen)
    assert r == "stale"
    await scheduler.tick(sf, c, T0 + 85 * S)
    await scheduler.tick(sf, c, T0 + 90 * S)
    assert (await turns(sf))[d].status == "active"


async def test_crashed_worker_blocks_only_until_expiry_plus_grace_then_recovery(sf):
    c = cfg(cap=10, CRAWLEE_REQUEST_TIMEOUT=30)  # grace = 35 s
    a = await biz(sf, "a")
    await rows(sf, a, 2)
    await scheduler.tick(sf, c, T0)
    d = await biz(sf, "d")
    await rows(sf, d, 1)
    await leased(sf, a, expires=T0 + 10 * S)  # worker dies; the lease would expire at T0+10s
    await request(sf, d, 5)
    await scheduler.tick(sf, c, T0 + 20 * S)  # expired 10 s ago: the HTTP request may still be running (grace 35 s)
    assert (await turns(sf))[a].status == "draining" and d not in await turns(sf)
    await scheduler.tick(sf, c, T0 + 60 * S)  # beyond expiry + grace: fenced by time, treated as dead
    assert (await turns(sf))[d].status == "active" and (await status(sf, a)).status == "paused"
    async with sf() as s, s.begin():
        rec, _ = await queue.recover_and_schedule(s, T0 + 61 * S, c)
    assert rec == 1  # the abandoned row is recovered (retry counted)
    assert await scalar(sf, "SELECT count(*) FROM crawl_queue WHERE business_id = :b AND status = 'retry_wait'", b=a) == 1


# ---------- completion model ----------

async def test_temporary_inactivity_never_releases_the_owner(sf):
    c = cfg(cap=3, KEENABLE_DAILY_REQUEST_LIMIT=0)
    a = await biz(sf, "a")
    d = await biz(sf, "d", work=False)
    async with sf() as s, s.begin():  # loop RUNNING, a retry far in the future, no finished batch yet: waiting, not done
        await s.execute(text("UPDATE pipeline_states SET status = 'RUNNING' WHERE business_id = :b"), {"b": d})
    await rows(sf, d, 1, status="retry_wait", at=T0 + 5 * H)
    await profile(sf, d)
    await request(sf, d, 9)
    for i in range(0, 8):
        await scheduler.tick(sf, c, T0 + 10 * i * S)
    assert await owners(sf) == [d]
    t = await turns(sf)
    assert t[d].status == "active" and a not in t or t[a].status != "active"  # others stay paused/unstarted while D waits
    await drop_rows(sf, d)  # empty runnable queue, daily Keenable limit, loop RUNNING, no batch completed since ownership
    for i in range(8, 14):
        await scheduler.tick(sf, c, T0 + 10 * i * S)
    assert await owners(sf) == [d] and (await turns(sf))[d].status == "active"
    async with sf() as s, s.begin():  # a discovery cycle finished after ownership began and nothing is open: genuinely done
        await s.execute(text("UPDATE pipeline_states SET last_batch_completed_at = :t WHERE business_id = :b"), {"t": T0 + 200 * S, "b": d})
    await scheduler.tick(sf, c, T0 + 210 * S)
    assert await owners(sf) == []
    assert await scalar(sf, "SELECT count(*) FROM scheduler_events WHERE business_id = :b AND event = 'PRIORITY_RELEASED' AND detail->>'reason' = 'COMPLETED'", b=d) == 1


async def test_open_batch_or_profile_job_is_not_completion(sf):
    c = cfg(cap=3)
    d = await biz(sf, "d", work=False)
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO pipeline_runs (business_id, stage, status, run_after) VALUES (:b, 'profile', 'queued', :t)"), {"b": d, "t": T0 + 5 * H})
    await request(sf, d, 9)
    for i in range(5):
        await scheduler.tick(sf, c, T0 + 10 * i * S)
    assert await owners(sf) == [d]  # profile job delayed: waiting, still owner


async def test_budget_ends_exclusivity_and_failure_releases(sf):
    c = settings(SCHEDULER_ENABLED=True, SCHEDULER_MAX_ACTIVE_BUSINESSES=3, SCHEDULER_TURN_SECONDS=100, SCHEDULER_MAX_ACCRUAL_GAP_SECONDS=1000)
    a = await biz(sf, "a")
    d = await biz(sf, "d")
    await rows(sf, d, 1, status="retry_wait", at=T0 + 5 * H)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE pipeline_states SET status = 'RUNNING' WHERE business_id = :b"), {"b": d})
    await request(sf, d, 9)
    await scheduler.tick(sf, c, T0)
    await scheduler.tick(sf, c, T0 + 10 * S)
    assert await owners(sf) == [d]
    await scheduler.tick(sf, c, T0 + 200 * S)  # budget (100 s) used up while waiting
    assert await owners(sf) == []
    assert await scalar(sf, "SELECT count(*) FROM scheduler_events WHERE business_id = :b AND detail->>'reason' = 'BUDGET'", b=d) == 1
    for i in range(1, 4):
        await scheduler.tick(sf, c, T0 + (200 + 5 * i) * S)
    assert (await turns(sf))[a].status == "active"  # nobody stays blocked
    # terminal failure: loop in ERROR and nothing left to run
    e = await biz(sf, "e", work=False)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE pipeline_states SET status = 'ERROR' WHERE business_id = :b"), {"b": e})
    await request(sf, e, 9, T0 + 300 * S)
    await scheduler.tick(sf, c, T0 + 300 * S)  # granted
    await scheduler.tick(sf, c, T0 + 305 * S)  # judged: terminal failure
    assert await scalar(sf, "SELECT count(*) FROM scheduler_events WHERE business_id = :b AND detail->>'reason' = 'FAILED'", b=e) == 1
    assert await owners(sf) == []


# ---------- switching, ordering, removal ----------

async def test_priority_switch_d_to_e_and_ordering_policy(sf):
    c = cfg(cap=10)
    a = await biz(sf, "a")
    d, e, f = [await biz(sf, x) for x in "def"]
    for b in (a, d, e, f):
        await rows(sf, b, 2)
    await scheduler.tick(sf, c, T0)
    await request(sf, d, 5, T0 + 1 * S)
    await scheduler.tick(sf, c, T0 + 2 * S)
    await scheduler.tick(sf, c, T0 + 4 * S)
    assert await owners(sf) == [d] and (await turns(sf))[d].status == "active"
    await request(sf, e, 5, T0 + 5 * S)  # equal priority, later request: queued, D keeps ownership
    await request(sf, f, 1, T0 + 5 * S)
    await scheduler.tick(sf, c, T0 + 6 * S)
    assert await owners(sf) == [d]
    await request(sf, e, 7, T0 + 7 * S)  # strictly higher: safe handoff
    await leased(sf, d)
    await scheduler.tick(sf, c, T0 + 8 * S)
    assert await owners(sf) == [e] and (await turns(sf))[d].status == "draining"
    assert e not in {b for b, r in (await turns(sf)).items() if r.status == "active"}  # E waits for D to be quiescent
    assert await lease_all(sf, c, T0 + 9 * S) == []
    await release_leases(sf, d)
    await scheduler.tick(sf, c, T0 + 10 * S)
    t = await turns(sf)
    assert t[e].status == "active" and t[d].status == "paused" and a in t and t[a].status != "active"
    assert len(await owners(sf)) == 1
    await drop_rows(sf, e)  # E done -> D (still queued, strictly next by order) becomes the owner, F after it
    await scheduler.tick(sf, c, T0 + 20 * S)
    await scheduler.tick(sf, c, T0 + 25 * S)
    assert await owners(sf) == [d]
    t = await turns(sf)
    assert t[d].status == "active" and t[d].id == (await status(sf, d)).id  # same turn resumed


async def test_equal_priority_order_is_request_time_then_id(sf):
    c = cfg(cap=10)
    x, y = await biz(sf, "x"), await biz(sf, "y")
    await request(sf, y, 5, T0 + 1 * S)
    await request(sf, x, 5, T0 + 2 * S)
    await scheduler.tick(sf, c, T0 + 3 * S)
    assert await owners(sf) == [y]  # earlier request wins although its id is higher
    await drop_rows(sf, y)
    await scheduler.tick(sf, c, T0 + 4 * S)
    assert await owners(sf) == [x]


async def test_priority_removal_via_admin_api_restores_normal_scheduling(sf, make_client):
    c = cfg(cap=10)
    ids = await start_three(sf, c)
    d = await biz(sf, "d")
    await rows(sf, d, 3)
    cl = make_client([], SCHEDULER_ENABLED=True, SCHEDULER_ADMIN_TOKEN="s")
    h = {"X-Admin-Token": "s"}
    assert (await cl.post("/admin/scheduler/businesses/d.com/priority", json={"priority": 10}, headers=h)).status_code == 200
    stamp = await scalar(sf, "SELECT priority_set_at FROM business_schedule WHERE business_id = :b", b=d)
    assert (await cl.post("/admin/scheduler/businesses/d.com/priority", json={"priority": 10}, headers=h)).status_code == 200
    assert await scalar(sf, "SELECT priority_set_at FROM business_schedule WHERE business_id = :b", b=d) == stamp  # a repeat never queue-jumps
    await scheduler.tick(sf, c, T0)
    await scheduler.tick(sf, c, T0 + 5 * S)
    assert await owners(sf) == [d]
    assert (await turns(sf))[d].status == "active"
    assert (await cl.post("/admin/scheduler/businesses/d.com/priority", json={"priority": None}, headers=h)).json()["priority"] == 0
    for i in range(1, 5):
        await scheduler.tick(sf, c, T0 + (5 + 5 * i) * S)
    assert await owners(sf) == []
    t = await turns(sf)
    assert {t[b].status for b in ids} == {"active"}  # paused ones resumed
    assert all(r.status in ("active", "paused") for r in t.values())  # nothing stuck in draining
    assert await scalar(sf, "SELECT priority_set_at IS NULL AND priority_done_at IS NULL FROM business_schedule WHERE business_id = :b", b=d)


async def test_held_owner_is_released_without_blocking_others(sf):
    c = cfg(cap=10)
    ids = await start_three(sf, c)
    d = await biz(sf, "d")
    await rows(sf, d, 1)
    await request(sf, d, 5)
    await scheduler.tick(sf, c, T0 + 5 * S)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_schedule SET held = true WHERE business_id = :b"), {"b": d})
    for i in range(1, 5):
        await scheduler.tick(sf, c, T0 + (5 + 5 * i) * S)
    assert await owners(sf) == [] and {(await turns(sf))[b].status for b in ids} == {"active"}


# ---------- concurrency / atomic gates / restart ----------

async def test_concurrent_ticks_one_owner_one_active_turn(sf):
    c = cfg(cap=10)
    ids = await start_three(sf, c)
    d, e = await biz(sf, "d"), await biz(sf, "e")
    for b in (d, e):
        await rows(sf, b, 2)
    await request(sf, d, 5, T0 + 1 * S)
    await request(sf, e, 5, T0 + 2 * S)
    await asyncio.gather(*[scheduler.tick(sf, c, T0 + (3 + i) * S) for i in range(8)])
    assert len(await owners(sf)) == 1
    for i in range(4):
        await asyncio.gather(*[scheduler.tick(sf, c, T0 + (20 + 5 * i + j) * S) for j in range(4)])
    t = await turns(sf)
    assert await owners(sf) == [d]
    assert [b for b, r in t.items() if r.status in ("active", "draining")] == [d]
    assert await scalar(sf, "SELECT count(*) FROM (SELECT business_id FROM execution_turns WHERE status IN ('active','draining','paused') GROUP BY 1 HAVING count(*) > 1) x") == 0


async def test_claim_blocks_behind_an_uncommitted_yield_and_then_sees_it(sf):
    """A lease must not be granted on a turn that another transaction is already yielding (no stale eligibility)."""
    c = cfg(cap=10)
    a = await biz(sf, "a")
    await rows(sf, a, 2)
    await scheduler.tick(sf, c, T0)
    s1 = sf()
    await s1.begin()
    await s1.execute(text("UPDATE execution_turns SET status = 'draining', reason = 'EXCLUSIVE' WHERE business_id = :b"), {"b": a})  # uncommitted yield
    task = asyncio.create_task(lease_all(sf, c, T0 + S))
    await asyncio.sleep(0.4)
    assert not task.done()  # the claim waits for the turn row instead of using a stale 'active'
    await s1.commit()
    await s1.close()
    assert await asyncio.wait_for(task, 5) == []


async def test_tick_waits_for_an_uncommitted_claim_and_then_sees_its_lease(sf):
    c = cfg(cap=10)
    a = await biz(sf, "a")
    await rows(sf, a, 2)
    d = await biz(sf, "d")
    await rows(sf, d, 1)
    await scheduler.tick(sf, c, T0)
    await request(sf, d, 5)
    s1 = sf()
    await s1.begin()
    got = await queue.lease(s1, "wk", T0 + S, c)  # claim in progress, not committed
    assert got
    task = asyncio.create_task(scheduler.tick(sf, c, T0 + 2 * S))
    await asyncio.sleep(0.4)
    assert not task.done()
    await s1.commit()
    await s1.close()
    await asyncio.wait_for(task, 5)
    t = await turns(sf)
    assert t[a].status == "draining"  # NOT paused: the freshly committed lease is in flight


async def test_restart_recovers_owner_and_drains_from_database(sf):
    c = cfg(cap=10)
    ids = await start_three(sf, c)
    d = await biz(sf, "d")
    await rows(sf, d, 2)
    await leased(sf, ids[0])
    await request(sf, d, 5)
    await scheduler.tick(sf, c, T0 + 5 * S)
    c2 = cfg(cap=10)  # "new process": nothing but the database survives
    await scheduler.on_worker_start(sf, T0 + 6 * S)
    await scheduler.tick(sf, c2, T0 + 7 * S)
    assert await owners(sf) == [d] and (await turns(sf))[ids[0]].status == "draining"
    await release_leases(sf, ids[0])
    await scheduler.tick(sf, c2, T0 + 9 * S)
    assert (await turns(sf))[d].status == "active" and await owners(sf) == [d]


# ---------- lease renewal / heartbeat ----------

async def real_rows(sf, name="r", n=2):
    async with sf() as s, s.begin():
        b = Business(domain=f"{name}.com", original_url=f"https://{name}.com", normalized_domain=f"{name}.com")
        s.add(b)
        await s.flush()
        s.add(PipelineState(business_id=b.id, status="PAUSED"))
        for i in range(n):
            s.add(CrawlQueue(business_id=b.id, url=f"https://{name}{i}.org/p", canonical_url=f"https://{name}{i}.org/p", referring_domain=f"{name}{i}.org",
                             provider="keenable", status="pending", next_crawl_at=utcnow() - H, first_discovered_at=utcnow() - H))
        return b.id


async def test_renewal_extends_past_original_expiry_and_rejects_foreign_or_stale(sf):
    c = settings(CRAWLEE_LEASE_SECONDS=2)
    b = await real_rows(sf)
    async with sf() as s, s.begin():
        got = await queue.lease(s, "w1", utcnow(), c)
    leases = {r.id: r.lease_gen for r in got}
    await asyncio.sleep(1.2)
    async with sf() as s, s.begin():
        assert await queue.renew(s, "w1", leases, c) == set(leases)
        assert await queue.renew(s, "other", leases, c) == set()  # not the owner
        assert await queue.renew(s, "w1", {i: g + 1 for i, g in leases.items()}, c) == set()  # obsolete / wrong generation
    await asyncio.sleep(1.2)  # 2.4 s after the grant: the ORIGINAL lease is over, the renewed one is not
    qid = next(iter(leases))
    async with sf() as s, s.begin():
        assert await queue.hold(s, qid, "w1", leases[qid]) is True
    await asyncio.sleep(2.2)  # no more renewals: expires
    async with sf() as s, s.begin():
        assert await queue.renew(s, "w1", leases, c) == set()
        assert await queue.hold(s, qid, "w1", leases[qid]) is False
    assert b


async def test_superseded_worker_cannot_renew_or_overwrite(sf):
    c = settings(CRAWLEE_LEASE_SECONDS=1)
    await real_rows(sf, n=1)
    async with sf() as s, s.begin():
        (ra,) = await queue.lease(s, "A", utcnow(), c)
    qid, gen_a = ra.id, ra.lease_gen
    await asyncio.sleep(1.3)
    async with sf() as s, s.begin():
        await queue.recover_and_schedule(s, utcnow(), c)
        await s.execute(text("UPDATE crawl_queue SET next_crawl_at = :n"), {"n": utcnow() - S})
    async with sf() as s, s.begin():
        (rb,) = await queue.lease(s, "B", utcnow(), c)
    assert rb.id == qid and rb.lease_gen > gen_a
    async with sf() as s, s.begin():
        assert await queue.renew(s, "A", {qid: gen_a}, c) == set()
        assert await queue.finish(s, qid, outcome="ok", http_status=200, error=None, now=utcnow(), retry_count=0, settings=c, worker_id="A", lease_gen=gen_a) == "stale"
    async with sf() as s, s.begin():
        assert await queue.finish(s, qid, outcome="ok", http_status=200, error=None, now=utcnow(), retry_count=0, settings=c, worker_id="B", lease_gen=rb.lease_gen) != "stale"
    assert await scalar(sf, "SELECT status FROM crawl_queue WHERE id = :i", i=qid) == "completed"


async def test_heartbeat_keeps_a_long_batch_alive_and_stops_when_business_loses_its_turn(sf):
    c = settings(SCHEDULER_ENABLED=True, SCHEDULER_MAX_ACTIVE_BUSINESSES=5, CRAWLEE_LEASE_SECONDS=3, SCHEDULER_DRAIN_SECONDS=1, CRAWLEE_HOST_MIN_INTERVAL=0)
    bid = await real_rows(sf, n=2)
    await scheduler.tick(sf, c)  # real clock: active turn
    async with sf() as s, s.begin():
        got = await queue.lease(s, "hb", utcnow(), c)
    assert len(got) == 2
    jobs = [svc.Job(id=r.id, business_id=bid, url=r.url, depth=0, provider="keenable", retry_count=0, render_js=False, target_domain="r.com",
                    keywords=[], lease_gen=r.lease_gen) for r in got]
    runner = BatchRunner(sf, c, "hb")
    hb = asyncio.create_task(runner._heartbeat(jobs))  # beats every 1 s
    await asyncio.sleep(4.2)  # longer than the 3 s lease
    async with sf() as s, s.begin():
        assert await queue.hold(s, jobs[0].id, "hb", jobs[0].lease_gen) is True
    assert not runner.lost and await runner._authorized(jobs[0])
    async with sf() as s, s.begin():  # the business starts yielding: drain window is 1 s
        await s.execute(text("UPDATE execution_turns SET status = 'draining', reason = 'EXCLUSIVE', drain_started_at = now()"))
    runner._auth.clear()
    assert not await runner._authorized(jobs[0])  # no NEW request for a draining business
    await asyncio.sleep(2.5)  # beats after the window are refused
    hb.cancel()
    await asyncio.gather(hb, return_exceptions=True)
    assert {j.id for j in jobs} == runner.lost


async def test_gate_defers_unstarted_urls_of_a_yielding_business(sf):
    c = settings(SCHEDULER_ENABLED=True, CRAWLEE_HOST_MIN_INTERVAL=0)
    bid = await real_rows(sf, n=1)
    await scheduler.tick(sf, c)
    async with sf() as s, s.begin():
        (r,) = await queue.lease(s, "g", utcnow(), c)
    job = svc.Job(id=r.id, business_id=bid, url=r.url, depth=0, provider="keenable", retry_count=0, render_js=False, target_domain="r.com", keywords=[], lease_gen=r.lease_gen)
    runner = BatchRunner(sf, c, "g")
    runner.by_key = {"k": job}
    ctx = SimpleNamespace(request=SimpleNamespace(url=job.url, unique_key="k"))
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE execution_turns SET status = 'draining', reason = 'EXCLUSIVE', drain_started_at = now()"))
    with pytest.raises(DeferredError):
        await runner._gate(ctx)
    await runner._defer(job, utcnow())  # what _on_failed does: back to the queue, no attempt consumed
    assert await scalar(sf, "SELECT status FROM crawl_queue WHERE id = :i", i=job.id) == "pending"
    assert await scalar(sf, "SELECT retry_count FROM crawl_queue WHERE id = :i", i=job.id) == 0


# ---------- every claim path ----------

async def test_every_claim_path_refuses_a_business_without_an_active_turn(sf):
    from app.services import discovery_service as discovery
    c = cfg(cap=1)
    a, b = await biz(sf, "a"), await biz(sf, "b")
    await rows(sf, a, 1)
    await rows(sf, b, 1)
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO pipeline_runs (business_id, stage, status, run_after) VALUES (:a, 'profile', 'queued', :t), (:b, 'profile', 'queued', :t)"),
                        {"a": a, "b": b, "t": T0 - H})
    await scheduler.tick(sf, c, T0)
    job = await discovery.claim_job(sf, "w", c, T0)
    assert job is not None and job.business_id == a  # B holds no turn
    assert await discovery.claim_job(sf, "w", c, T0) is None
    async with sf() as s, s.begin():
        assert await scheduler.require_active(s, a) is True and await scheduler.require_active(s, b) is False


# ---------- separate OS processes, separate connections ----------

def _tick_proc(n, base_ts):
    async def go():
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
        from sqlalchemy.pool import NullPool
        eng = create_async_engine(TEST_URL, poolclass=NullPool)
        sf = async_sessionmaker(eng, expire_on_commit=False)
        c = cfg(cap=10)
        for i in range(n):
            await scheduler.tick(sf, c, datetime.fromtimestamp(base_ts + i, UTC))
            await asyncio.sleep(0.02)
        await eng.dispose()
    asyncio.run(go())


def _lease_proc(n, base_ts, finish_until):
    async def go():
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
        from sqlalchemy.pool import NullPool
        eng = create_async_engine(TEST_URL, poolclass=NullPool)
        sf = async_sessionmaker(eng, expire_on_commit=False)
        c = cfg(cap=10)
        t_end = time.time() + finish_until
        for i in range(n):
            async with sf() as s, s.begin():
                got = await queue.lease(s, "mp", datetime.fromtimestamp(base_ts + 1000, UTC), c)
            if time.time() < t_end:  # first phase: behave like a worker that finishes what it leased
                async with sf() as s, s.begin():
                    await s.execute(text("UPDATE crawl_queue SET status = 'completed', lease_owner = NULL, lease_expires_at = NULL WHERE id = ANY(:i)"), {"i": [r.id for r in got]})
            await asyncio.sleep(0.01)
        await eng.dispose()
    asyncio.run(go())


async def test_multiprocess_ticks_and_lease_claims_never_bypass_the_owner(sf):
    c = cfg(cap=10)
    ids = await start_three(sf, c, n_rows=60)
    d = await biz(sf, "d")
    await rows(sf, d, 60)
    base = T0.timestamp() + 100
    await request(sf, d, 5, T0 + 50 * S)
    ctx = multiprocessing.get_context("spawn")
    ps = [ctx.Process(target=_tick_proc, args=(40, base)), ctx.Process(target=_tick_proc, args=(40, base + 100)),
          ctx.Process(target=_lease_proc, args=(120, base, 1.5)), ctx.Process(target=_lease_proc, args=(120, base, 1.5))]
    for p in ps:
        p.start()
    for p in ps:
        p.join(120)
        assert p.exitcode == 0
    assert len(await owners(sf)) <= 1
    async with sf() as s:
        bad = (await s.execute(text("""SELECT count(*) FROM crawl_queue q JOIN execution_turns t ON t.business_id = q.business_id AND t.status IN ('paused','completed')
                                       WHERE q.status IN ('leased','running') AND q.lease_owner = 'mp'"""))).scalar_one()
        dup = (await s.execute(text("SELECT count(*) FROM (SELECT business_id FROM execution_turns WHERE status IN ('active','draining','paused') GROUP BY 1 HAVING count(*) > 1) x"))).scalar_one()
    assert bad == 0 and dup == 0  # no lease survives on a yielded business, no business has two open turns


# ---------- matrix additions: restart while owner active, budget across restart, throttled domains, event trail ----------

async def test_restart_while_owner_active_keeps_paused_paused_budget_intact_and_logs_events(sf):
    c = cfg(cap=10)
    ids = await start_three(sf, c)
    await scheduler.tick(sf, c, T0 + 60 * S)  # accrue budget on a, b, c
    d = await biz(sf, "d")
    await rows(sf, d, 2)
    await request(sf, d, 5, T0 + 61 * S)
    await scheduler.tick(sf, c, T0 + 62 * S)
    await scheduler.tick(sf, c, T0 + 70 * S)
    assert await owners(sf) == [d] and {(await status(sf, b)).status for b in ids} == {"paused"}
    snap = {b: await status(sf, b) for b in ids}
    assert all(r.used_s > 0 for r in snap.values())
    for i in range(3):  # three "process restarts" while D owns: the database alone carries the state
        await scheduler.on_worker_start(sf, T0 + (80 + i) * S)
        await scheduler.tick(sf, cfg(cap=10), T0 + (90 + i * 10) * S)
    assert await owners(sf) == [d] and (await status(sf, d)).status == "active"
    for b in ids:  # paused stay paused: same turn, same budget (no reset, no accrual while paused)
        now = await status(sf, b)
        assert (now.status, now.id, now.used_s) == ("paused", snap[b].id, snap[b].used_s)
    assert not [r for r in await lease_all(sf, c, T0 + 130 * S) if r.business_id != d]
    ev = lambda e: scalar(sf, "SELECT count(*) FROM scheduler_events WHERE event = :e", e=e)  # noqa: E731
    assert await ev("PRIORITY_GRANTED") == 1  # restarts never grant a second time
    assert await scalar(sf, "SELECT count(*) FROM scheduler_events WHERE event = 'DRAIN_REQUESTED' AND detail->>'reason' = 'EXCLUSIVE'") >= 3


async def test_request_stored_before_any_tick_is_granted_after_restart(sf):
    c = cfg(cap=3)
    d = await biz(sf, "d")
    await rows(sf, d, 1)
    await request(sf, d, 7)  # persisted, no scheduler ran yet ("priority queued")
    await scheduler.on_worker_start(sf, T0)
    await scheduler.tick(sf, c, T0 + S)
    await scheduler.tick(sf, c, T0 + 2 * S)
    assert await owners(sf) == [d] and (await status(sf, d)).status == "active"


async def test_throttled_domains_and_pending_work_keep_ownership(sf):
    c = cfg(cap=3, KEENABLE_DAILY_REQUEST_LIMIT=0)
    d = await biz(sf, "d", work=False)
    await rows(sf, d, 2, domain="slow.org")
    async with sf() as s, s.begin():  # the only domain is rate-limited for hours: rows stay pending, nothing runnable
        await s.execute(text("INSERT INTO domain_throttle (domain, blocked_until) VALUES ('slow.org', :t)"), {"t": T0 + 5 * H})
    await profile(sf, d)
    await request(sf, d, 4)
    for i in range(10):
        await scheduler.tick(sf, c, T0 + 10 * i * S)
    assert await owners(sf) == [d] and (await status(sf, d)).status == "active"
    assert await scalar(sf, "SELECT count(*) FROM crawl_queue WHERE business_id = :b AND status = 'pending'", b=d) == 2  # open work, throttle is only a delay
