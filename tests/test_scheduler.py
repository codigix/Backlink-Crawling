"""Central scheduler: turns, 3 h budget accounting (fake clock), preemption, slots/blocks, gates, admin API."""
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from app.models import Business, CrawlQueue, PipelineState
from app.repositories import crawl_queue_repository as queue
from app.services import scheduler
from tests.conftest import scalar, settings

T0 = datetime(2030, 1, 1, 12, 0, tzinfo=UTC)
H = timedelta(hours=1)


def cfg(**kw):
    return settings(SCHEDULER_ENABLED=True, SCHEDULER_MAX_ACTIVE_BUSINESSES=kw.pop("cap", 2), SCHEDULER_TURN_SECONDS=10800, **kw)


async def biz(sf, name: str, work=True) -> int:
    """A business with one due crawl job (= has work)."""
    async with sf() as s, s.begin():
        b = Business(domain=f"{name}.com", original_url=f"https://{name}.com", normalized_domain=f"{name}.com")
        s.add(b)
        await s.flush()
        s.add(PipelineState(business_id=b.id, status="PAUSED"))  # user-paused loop: only the crawl job counts as work
        if work:
            s.add(CrawlQueue(business_id=b.id, url=f"https://x.org/{name}", canonical_url=f"https://x.org/{name}", referring_domain="x.org",
                             provider="keenable", status="pending", next_crawl_at=T0 - H, first_discovered_at=T0 - H))
        return b.id


async def turns(sf):
    async with sf() as s:
        return {r.business_id: r for r in (await s.execute(text("SELECT * FROM execution_turns WHERE status <> 'completed'"))).all()}


async def prio(sf, bid, p):
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO business_schedule (business_id, priority) VALUES (:b, :p) ON CONFLICT (business_id) DO UPDATE SET priority = :p"), {"b": bid, "p": p})


async def test_automatic_24_7_with_capacity_and_new_businesses(sf):
    c = cfg(cap=2)
    a, b, d = [await biz(sf, n) for n in "abd"]
    await scheduler.tick(sf, c, T0)  # no slots configured: automatic mode
    t = await turns(sf)
    assert len(t) == 2 and all(r.status == "active" and r.budget_s == 10800 for r in t.values())
    assert d not in t  # waiting for capacity: no turn, no time consumed
    e = await biz(sf, "e")  # a business onboarded later is registered by the next tick
    await scheduler.tick(sf, c, T0 + timedelta(seconds=5))
    assert await scalar(sf, "SELECT count(*) FROM business_schedule") == 4


async def test_budget_survives_pause_and_only_active_time_is_charged(sf):
    c = cfg(cap=1)
    a = await biz(sf, "a")
    await scheduler.tick(sf, c, T0)
    await scheduler.tick(sf, c, T0 + timedelta(minutes=10))
    await scheduler.tick(sf, c, T0 + timedelta(minutes=20))
    await scheduler.tick(sf, c, T0 + timedelta(minutes=30))
    await scheduler.tick(sf, c, T0 + timedelta(minutes=45))
    await scheduler.tick(sf, c, T0 + timedelta(minutes=60))  # 1 h used (ticks are < the 15 min accrual cap apart)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_schedule SET held = true"))  # admin pause
    await scheduler.tick(sf, c, T0 + H + timedelta(seconds=5))  # -> draining, no in-flight work -> paused in the next tick
    await scheduler.tick(sf, c, T0 + H + timedelta(seconds=10))
    t = (await turns(sf))[a]
    assert t.status == "paused" and t.reason == "ADMIN_PAUSED"
    assert 3600 <= t.used_s <= 3630
    await scheduler.tick(sf, c, T0 + 10 * H)  # nine paused hours cost nothing
    assert (await turns(sf))[a].used_s == t.used_s
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_schedule SET held = false"))
    await scheduler.tick(sf, c, T0 + 10 * H + timedelta(seconds=1))
    r = (await turns(sf))[a]
    assert r.status == "active" and r.id == t.id and r.budget_s - r.used_s <= 7200  # same turn, NOT a fresh 3 h
    for i in range(1, 9):  # burn the remaining ~2 h
        await scheduler.tick(sf, c, T0 + 10 * H + timedelta(minutes=15 * i))
    await scheduler.tick(sf, c, T0 + 10 * H + timedelta(minutes=135))
    assert await scalar(sf, "SELECT status FROM execution_turns WHERE id = :i", i=t.id) == "completed"  # TIME_SLICE_EXPIRED ended the turn
    await scheduler.tick(sf, c, T0 + 12 * H + timedelta(minutes=30))
    n = await turns(sf)
    assert n[a].id != t.id and n[a].used_s <= c.scheduler_max_accrual_gap_seconds  # next normal turn gets a fresh budget (just charged one capped step)


async def test_accrual_is_capped_so_downtime_is_not_execution_time(sf):
    c = cfg(cap=1)
    a = await biz(sf, "a")
    await scheduler.tick(sf, c, T0)
    await scheduler.tick(sf, c, T0 + 24 * H)  # all workers were down for a day
    assert (await turns(sf))[a].used_s <= c.scheduler_max_accrual_gap_seconds


async def test_worker_downtime_is_not_charged(sf):
    c = cfg(cap=1)
    a = await biz(sf, "a")
    await scheduler.tick(sf, c, T0)
    await scheduler.tick(sf, c, T0 + timedelta(seconds=10))  # 10 s used, then every worker dies for 2 min (found live: it was billed)
    await scheduler.on_worker_start(sf, T0 + timedelta(minutes=2))
    await scheduler.tick(sf, c, T0 + timedelta(minutes=2, seconds=5))
    assert (await turns(sf))[a].used_s == 15


async def test_preemption_pauses_only_the_minimum_and_only_for_higher_priority(sf):
    c = cfg(cap=3)
    ids = [await biz(sf, f"b{i}") for i in range(1, 6)]  # B1..B5
    await scheduler.tick(sf, c, T0)
    assert set(await turns(sf)) == set(ids[:3])  # B1-B3 running, B4 and B5 queued
    await scheduler.tick(sf, c, T0 + timedelta(seconds=5))
    assert {r.status for r in (await turns(sf)).values()} == {"active"}  # equal priority never interrupts
    # a positive priority is now an EXCLUSIVE request (tests/test_exclusive_priority.py); numeric preemption remains for ordinary vs demoted (negative) businesses
    for b in ids[:4]:
        await prio(sf, b, -10)  # B1-B4 demoted: B5 (normal) outranks them
    out = await scheduler.tick(sf, c, T0 + timedelta(seconds=10))
    assert out["preempted"] == 1  # exactly one victim, not three
    t = await turns(sf)
    assert sorted(r.status for r in t.values()) == ["active", "active", "draining"]
    await scheduler.tick(sf, c, T0 + timedelta(seconds=15))  # nothing in flight: yields; B5 takes the slot in the same tick
    t = await turns(sf)
    assert ids[4] in t and t[ids[4]].status == "active"
    victim = [b for b in ids[:3] if t[b].status == "paused"]
    assert len(victim) == 1 and t[victim[0]].reason == "PREEMPTED"
    assert ids[3] not in t  # B4 (normal, still waiting) gets nothing: B5 took the only freed slot
    # B5's work finishes -> its turn ends; the preempted business resumes with its remaining budget
    async with sf() as s, s.begin():
        await s.execute(text("DELETE FROM crawl_queue WHERE business_id = :b"), {"b": ids[4]})
        await s.execute(text("UPDATE business_schedule SET priority = 0"))
    await scheduler.tick(sf, c, T0 + timedelta(seconds=20))
    await scheduler.tick(sf, c, T0 + timedelta(seconds=25))
    assert (await turns(sf)).get(ids[4]) is None


async def test_in_flight_work_blocks_yield_until_lease_ends(sf):
    c = cfg(cap=1)
    a = await biz(sf, "a")
    await scheduler.tick(sf, c, T0)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'running', lease_owner = 'w', lease_expires_at = :e"), {"e": T0 + H})
        await s.execute(text("UPDATE business_schedule SET held = true"))
    for i in range(1, 4):
        await scheduler.tick(sf, c, T0 + timedelta(seconds=10 * i))
    assert (await turns(sf))[a].status == "draining"  # capacity is NOT released while a worker still holds a lease
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'completed', lease_owner = NULL, lease_expires_at = NULL"))
    await scheduler.tick(sf, c, T0 + timedelta(minutes=1))
    assert (await turns(sf))[a].status == "paused"


async def test_gate_lease_only_for_active_turn(sf):
    c = cfg(cap=1)
    a, b = await biz(sf, "a"), await biz(sf, "b")
    await scheduler.tick(sf, c, T0)
    async with sf() as s, s.begin():
        rows = await queue.lease(s, "w", T0, c)
    assert {r.business_id for r in rows} == {a}  # b waits for capacity: it gets no crawl lease
    assert await scheduler.is_active(sf, c, a) and not await scheduler.is_active(sf, c, b)
    assert await scheduler.is_active(sf, settings(), b)  # scheduler disabled = legacy behaviour


async def test_idle_business_releases_capacity(sf):
    c = cfg(cap=1)
    a, b = await biz(sf, "a"), await biz(sf, "b")
    await scheduler.tick(sf, c, T0)
    async with sf() as s, s.begin():
        await s.execute(text("DELETE FROM crawl_queue WHERE business_id = :a"), {"a": a})
    await scheduler.tick(sf, c, T0 + timedelta(seconds=5))
    await scheduler.tick(sf, c, T0 + timedelta(seconds=10))
    assert set(await turns(sf)) == {b}


async def test_slots_assignment_block_and_reschedule(sf):
    c = cfg(cap=5)
    a, free = await biz(sf, "a"), await biz(sf, "free")
    async with sf() as s, s.begin():
        s1 = (await s.execute(text("INSERT INTO schedule_slots (starts_at, ends_at, capacity) VALUES (:a, :b, 1) RETURNING id"),
                              {"a": T0 + H, "b": T0 + 3 * H})).scalar_one()
        s2 = (await s.execute(text("INSERT INTO schedule_slots (starts_at, ends_at, capacity) VALUES (:a, :b, 1) RETURNING id"),
                              {"a": T0 + 5 * H, "b": T0 + 7 * H})).scalar_one()
        await s.execute(text("INSERT INTO slot_assignments (slot_id, business_id) VALUES (:s, :b)"), {"s": s1, "b": a})
    await scheduler.tick(sf, c, T0)
    t = await turns(sf)
    assert a not in t and free in t  # assigned business waits for its slot; unassigned business runs 24/7
    await scheduler.tick(sf, c, T0 + H + timedelta(seconds=1))
    assert (await turns(sf))[a].slot_id == s1
    async with sf() as s, s.begin():  # block slot 1 and reschedule via the same code the API uses
        from app.api.routes import scheduler_admin as adm
        await s.execute(text("INSERT INTO schedule_blocks (slot_id, starts_at, ends_at) VALUES (:s, :a, :b)"), {"s": s1, "a": T0, "b": T0 + 4 * H})
        assert await adm._reschedule_assignments(s, s1, T0, T0 + 4 * H) == 1
    await scheduler.tick(sf, c, T0 + H + timedelta(seconds=10))
    await scheduler.tick(sf, c, T0 + H + timedelta(seconds=20))
    t = (await turns(sf))[a]
    assert t.status == "paused" and t.reason == "ADMIN_BLOCKED" and t.budget_s - t.used_s > 10000  # state + budget kept
    assert await scalar(sf, "SELECT slot_id FROM slot_assignments WHERE business_id = :b", b=a) == s2  # moved to the next free slot, not lost
    await scheduler.tick(sf, c, T0 + 5 * H + timedelta(seconds=1))  # slot 2 opens: resumes the SAME turn
    r = (await turns(sf))[a]
    assert r.status == "active" and r.id == t.id and r.slot_id == s2


async def test_global_block_stops_everything(sf):
    c = cfg(cap=5)
    a = await biz(sf, "a")
    await scheduler.tick(sf, c, T0)
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO schedule_blocks (starts_at, ends_at) VALUES (:a, :b)"), {"a": T0, "b": T0 + 2 * H})
    await scheduler.tick(sf, c, T0 + timedelta(seconds=5))
    await scheduler.tick(sf, c, T0 + timedelta(seconds=10))
    assert (await turns(sf))[a].status == "paused"
    await scheduler.tick(sf, c, T0 + 3 * H)
    assert (await turns(sf))[a].status == "active"


async def test_concurrent_ticks_never_double_allocate(sf):
    import asyncio
    c = cfg(cap=2)
    for n in "abcd":
        await biz(sf, n)
    await asyncio.gather(*[scheduler.tick(sf, c, T0) for _ in range(6)])
    assert await scalar(sf, "SELECT count(*) FROM execution_turns WHERE status = 'active'") == 2
    assert await scalar(sf, "SELECT count(DISTINCT business_id) FROM execution_turns") == 2


async def test_admin_api_auth_and_priority(sf, make_client):
    a = await biz(sf, "a")
    h = {"X-Admin-Token": "s3cret"}
    off = make_client([], SCHEDULER_ENABLED=True)  # no token configured: refuse everything
    assert (await off.get("/admin/scheduler")).status_code == 403
    cl = make_client([], SCHEDULER_ENABLED=True, SCHEDULER_ADMIN_TOKEN="s3cret")
    assert (await cl.get("/admin/scheduler")).status_code == 401
    assert (await cl.get("/admin/scheduler", headers={"X-Admin-Token": "nope"})).status_code == 401
    assert (await cl.post("/admin/scheduler/businesses/a.com/priority", json={"priority": 5}, headers=h)).json()["priority"] == 5
    assert await scalar(sf, "SELECT priority FROM business_schedule WHERE business_id = :b", b=a) == 5
    r = await cl.post("/admin/scheduler/slots", json={"starts_at": "2030-01-01T10:00:00", "ends_at": "2030-01-01T09:00:00", "capacity": 1}, headers=h)
    assert r.status_code == 422  # end before start
    r = await cl.post("/admin/scheduler/slots", json={"starts_at": "2030-01-01T10:00:00", "ends_at": "2030-01-01T12:00:00", "capacity": 2}, headers=h)
    assert r.status_code == 201
    assert (await cl.post(f"/admin/scheduler/slots/{r.json()['id']}/assign", json={"domains": ["a.com"]}, headers=h)).status_code == 200
    ov = (await cl.get("/admin/scheduler", headers=h)).json()
    assert ov["capacity"] == 10 and ov["slots"][0]["assigned"] == 1
    assert (await cl.post("/admin/scheduler/businesses/a.com/pause", headers=h)).json()["held"] is True


async def test_assignment_made_after_turn_started_still_binds(sf):
    c = cfg(cap=5)
    a = await biz(sf, "a")
    await scheduler.tick(sf, c, T0)  # running in automatic mode, no slot
    assert (await turns(sf))[a].slot_id is None
    async with sf() as s, s.begin():  # found live: this assignment used to be ignored until the 3 h turn ended
        sid = (await s.execute(text("INSERT INTO schedule_slots (starts_at, ends_at, capacity) VALUES (:a, :b, 1) RETURNING id"),
                               {"a": T0 - H, "b": T0 + 2 * H})).scalar_one()
        await s.execute(text("INSERT INTO slot_assignments (slot_id, business_id) VALUES (:s, :b)"), {"s": sid, "b": a})
    for i in (1, 2):
        await scheduler.tick(sf, c, T0 + timedelta(seconds=5 * i))
    r = (await turns(sf))[a]
    assert r.status == "active" and r.slot_id == sid  # drained, then re-granted inside its slot (same turn, budget kept)


async def test_business_waiting_for_keenable_daily_limit_does_not_hold_a_seat(sf):
    """Found live: with the daily limit reached, a business whose only 'work' was starting the next search sat on a seat for its whole turn."""
    c = cfg(cap=1, KEENABLE_DAILY_REQUEST_LIMIT=1)
    async with sf() as s, s.begin():
        b = Business(domain="idle.com", original_url="https://idle.com", normalized_domain="idle.com")
        s.add(b)
        await s.flush()
        s.add(PipelineState(business_id=b.id, status="RUNNING"))  # nothing but "start the next search"
    idle = b.id
    busy = await biz(sf, "busy")  # real crawl work, higher id
    await scheduler.tick(sf, c, T0)
    assert set(await turns(sf)) == {idle}  # budget left: the loop counts as work
    async with sf() as s, s.begin():  # today's single allowed search has been used
        await s.execute(text("INSERT INTO discovery_batches (business_id, batch_number, status, started_at) VALUES (:b, 1, 'COMPLETED', :t)"), {"b": idle, "t": T0})
    for i in (1, 2, 3):
        await scheduler.tick(sf, c, T0 + timedelta(seconds=5 * i))
    assert set(await turns(sf)) == {busy}  # the seat went to the business that can actually work


async def test_retry_backoff_does_not_hold_a_seat(sf):
    """Found live: a business whose open batch only had retry_wait jobs due in the future kept its seat for the whole turn."""
    c = cfg(cap=1)
    waiting = await biz(sf, "waiting")
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'retry_wait', next_crawl_at = :t WHERE business_id = :b"), {"t": T0 + H, "b": waiting})
        await s.execute(text("INSERT INTO discovery_batches (business_id, batch_number, status) VALUES (:b, 1, 'CRAWLING')"), {"b": waiting})
    busy = await biz(sf, "busy")
    await scheduler.tick(sf, c, T0)
    assert set(await turns(sf)) == {busy}  # backoff = no seat; the seat goes to real work
    async with sf() as s, s.begin():  # a search that failed into ERROR must not hold one either
        await s.execute(text("DELETE FROM crawl_queue WHERE business_id = :b"), {"b": busy})
        await s.execute(text("INSERT INTO discovery_batches (business_id, batch_number, status) VALUES (:b, 1, 'SEARCH_PENDING')"), {"b": busy})
        await s.execute(text("UPDATE pipeline_states SET status = 'ERROR' WHERE business_id = :b"), {"b": busy})
    for i in (1, 2, 3):
        await scheduler.tick(sf, c, T0 + timedelta(seconds=5 * i))
    assert await turns(sf) == {}
