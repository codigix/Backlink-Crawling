"""Regression tests for scheduler defects A-E: priority/holds must hold through coordinator, crawl lease, slots and the admin API."""
from datetime import timedelta

from sqlalchemy import text

from app.models import CrawlQueue
from app.repositories import crawl_queue_repository as queue
from app.services import coordinator, pipeline_service, scheduler
from tests.conftest import scalar, settings
from tests.test_scheduler import H, T0, biz, cfg, prio, turns


async def mk_slot(sf, start, end, cap=1):
    async with sf() as s, s.begin():
        return (await s.execute(text("INSERT INTO schedule_slots (starts_at, ends_at, capacity) VALUES (:a, :b, :c) RETURNING id"),
                                {"a": start, "b": end, "c": cap})).scalar_one()


async def assign(sf, sid, *bids):
    async with sf() as s, s.begin():
        for b in bids:
            await s.execute(text("INSERT INTO slot_assignments (slot_id, business_id) VALUES (:s, :b)"), {"s": sid, "b": b})


async def add_rows(sf, bid, n):
    async with sf() as s, s.begin():
        for i in range(n):
            u = f"https://h{bid}-{i}.org/p"
            s.add(CrawlQueue(business_id=bid, url=u, canonical_url=u, referring_domain=f"h{bid}-{i}.org", provider="keenable", status="pending",
                             priority=50, next_crawl_at=T0 - H, first_discovered_at=T0 - H))


async def stepped(sf, monkeypatch, c, now):
    seen = []

    async def fake(sf_, st, llm, kn, bid, status, na, now_):
        seen.append(bid)
        return 0
    monkeypatch.setattr(coordinator, "step_business", fake)
    await coordinator.coordinate_once(sf, c, None, None, now)
    return seen


# ---------------- A: coordinator ----------------

async def _running(sf, n):
    ids = [await biz(sf, f"b{i:02d}", work=False) for i in range(n)]
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE pipeline_states SET status = 'RUNNING'"))
    return ids


async def test_A_coordinator_steps_the_seat_holder_not_the_first_20(sf, monkeypatch):
    c = cfg(cap=1)
    ids = await _running(sf, 25)
    vip = ids[-1]
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE pipeline_states SET last_batch_completed_at = :t WHERE business_id = :b"), {"t": T0 - H, "b": vip})
    await prio(sf, vip, 50)
    await scheduler.tick(sf, c, T0)
    assert list(await turns(sf)) == [vip]
    assert await stepped(sf, monkeypatch, c, T0 + H) == [vip]  # nobody else holds a turn: nobody else is stepped


async def test_A_held_business_does_not_occupy_the_limit(sf, monkeypatch):
    c = cfg(cap=3)
    ids = await _running(sf, 3)
    await scheduler.tick(sf, c, T0)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_schedule SET held = true WHERE business_id = :b"), {"b": ids[0]})
    seen = await stepped(sf, monkeypatch, c, T0 + timedelta(seconds=1))
    assert ids[0] not in seen and set(seen) == set(ids[1:])


async def test_A_priority_orders_the_coordinator(sf, monkeypatch):
    c = cfg(cap=5)
    ids = await _running(sf, 3)
    await scheduler.tick(sf, c, T0)
    await prio(sf, ids[2], 9)
    assert (await stepped(sf, monkeypatch, c, T0 + timedelta(seconds=1)))[0] == ids[2]


async def test_A_in_flight_crawling_batch_still_finishes_without_a_turn(sf):
    c = cfg(cap=1)
    a = await biz(sf, "a", work=False)
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE pipeline_states SET status = 'RUNNING' WHERE business_id = :b"), {"b": a})
        await s.execute(text("""INSERT INTO discovery_batches (business_id, batch_number, status, started_at) VALUES (:b, 1, 'CRAWLING', :t)"""),
                        {"b": a, "t": T0})
        await s.execute(text("INSERT INTO business_schedule (business_id) VALUES (:b) ON CONFLICT DO NOTHING"), {"b": a})
        await s.execute(text("UPDATE business_schedule SET held = true WHERE business_id = :b"), {"b": a})  # held: no turn
    await scheduler.tick(sf, c, T0)
    assert not await scheduler.is_active(sf, c, a)
    await coordinator.coordinate_once(sf, c, None, None, T0 + H)
    assert await scalar(sf, "SELECT status FROM discovery_batches WHERE business_id = :b", b=a) == "COMPLETED"


# ---------------- B: admin hold vs start ----------------

async def test_B_start_does_not_bypass_hold_and_resume_reenables(sf, make_client):
    c = cfg(cap=3)
    a = await biz(sf, "a")
    h = {"X-Admin-Token": "s"}
    cl = make_client([], SCHEDULER_ENABLED=True, SCHEDULER_ADMIN_TOKEN="s", SCHEDULER_MAX_ACTIVE_BUSINESSES=3)
    assert (await cl.post("/admin/scheduler/businesses/a.com/pause", headers=h)).status_code == 200
    jobs_before = await scalar(sf, "SELECT count(*) FROM pipeline_runs")
    r = await cl.post("/discovery/pipeline/a.com/start")
    assert r.status_code == 200 and r.json()["status"] == "held" and "resume" in r.json()["message"]
    assert await scalar(sf, "SELECT count(*) FROM pipeline_runs") == jobs_before  # no duplicate profile job
    assert await scalar(sf, "SELECT held FROM business_schedule WHERE business_id = :b", b=a) is True
    await scheduler.tick(sf, c, T0)
    assert await turns(sf) == {}
    assert (await cl.post("/admin/scheduler/businesses/a.com/resume", headers=h)).status_code == 200
    await scheduler.tick(sf, c, T0 + timedelta(seconds=5))
    assert (await turns(sf))[a].status == "active"


async def test_B_start_unheld_is_unchanged(sf):
    await biz(sf, "a")
    r = await pipeline_service.start(sf, cfg(), "a.com")
    assert r.status == "queued"


# ---------------- C: crawl lease priority ----------------

async def test_C_lease_serves_highest_priority_first_and_keeps_fencing(sf):
    c = cfg(cap=5, CRAWLEE_BATCH_SIZE=2)
    ids = [await biz(sf, n, work=False) for n in ("a", "b", "c")]
    for b, p in zip(ids, (10, 20, 100)):
        await add_rows(sf, b, 5)
        await prio(sf, b, p)
    await scheduler.tick(sf, c, T0)
    async with sf() as s, s.begin():
        got = await queue.lease(s, "w1", T0, c)
    assert [r.business_id for r in got] == [ids[2]] * 2 and all(r.lease_gen == 1 for r in got)
    async with sf() as s, s.begin():
        again = await queue.lease(s, "w2", T0, c)  # leased rows are not handed out twice
    assert not ({r.id for r in got} & {r.id for r in again})


async def test_C_equal_priority_is_round_robin(sf):
    c = cfg(cap=5, CRAWLEE_BATCH_SIZE=4)
    ids = [await biz(sf, n, work=False) for n in ("a", "b", "c")]
    for b in ids:
        await add_rows(sf, b, 5)
    await prio(sf, ids[1], -1)  # b, c demoted (positive priority is exclusive now): a is the higher tier, b and c are equal
    await prio(sf, ids[2], -1)
    await scheduler.tick(sf, c, T0)
    async with sf() as s, s.begin():
        got = await queue.lease(s, "w1", T0, c)
    assert [r.business_id for r in got].count(ids[0]) == 4  # higher tier fills the batch
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'completed' WHERE business_id = :b"), {"b": ids[0]})
        got = await queue.lease(s, "w1", T0, c)
    n = [r.business_id for r in got]
    assert n.count(ids[1]) == 2 and n.count(ids[2]) == 2


# ---------------- D: expired slots ----------------

async def test_D_expired_assignment_waits_then_future_slot_makes_it_eligible(sf):
    c = cfg(cap=3)
    a = await biz(sf, "a")
    old = await mk_slot(sf, T0 - 3 * H, T0 - H)
    await assign(sf, old, a)
    for i in range(3):
        await scheduler.tick(sf, c, T0 + timedelta(seconds=5 * i))
    assert await turns(sf) == {}  # not unrestricted
    new = await mk_slot(sf, T0 - H, T0 + 5 * H)
    await assign(sf, new, a)
    await scheduler.tick(sf, c, T0 + timedelta(seconds=20))
    t = (await turns(sf))[a]
    assert t.status == "active" and t.slot_id == new


async def test_D_unassigned_business_still_runs_automatically(sf):
    a = await biz(sf, "a")
    await scheduler.tick(sf, cfg(cap=3), T0)
    assert (await turns(sf))[a].slot_id is None


# ---------------- E: slot preemption ----------------

async def test_E_higher_priority_takes_a_full_slot_after_safe_drain(sf):
    c = cfg(cap=5)
    lo, hi, other = [await biz(sf, n) for n in ("lo", "hi", "other")]
    s1 = await mk_slot(sf, T0 - H, T0 + 5 * H)
    s2 = await mk_slot(sf, T0 - H, T0 + 5 * H)
    await assign(sf, s1, lo, hi)
    await assign(sf, s2, other)
    await scheduler.tick(sf, c, T0)
    assert (await turns(sf))[lo].status == "active" and hi not in await turns(sf)
    await prio(sf, lo, -100)  # lo demoted (positive priority is exclusive now): hi outranks it
    # in-flight work: the victim must drain, not be revoked
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'leased', lease_owner = 'w', lease_expires_at = :e WHERE business_id = :b"),
                        {"e": T0 + H, "b": lo})
    out = await scheduler.tick(sf, c, T0 + timedelta(seconds=5))
    t = await turns(sf)
    assert out["preempted"] == 1 and t[lo].status == "draining" and t[other].status == "active" and hi not in t
    out = await scheduler.tick(sf, c, T0 + timedelta(seconds=10))
    assert out["preempted"] == 0 and (await turns(sf))[lo].status == "draining"  # still in flight: seat not released, no second victim
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE crawl_queue SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL WHERE business_id = :b"), {"b": lo})
    await scheduler.tick(sf, c, T0 + timedelta(seconds=15))
    t = await turns(sf)
    assert t[hi].status == "active" and t[hi].slot_id == s1 and t[lo].status == "paused" and t[lo].reason == "PREEMPTED"
    assert t[other].status == "active"


async def test_E_equal_priority_never_preempts_in_a_slot(sf):
    c = cfg(cap=5)
    x, y = await biz(sf, "x"), await biz(sf, "y")
    sid = await mk_slot(sf, T0 - H, T0 + 5 * H)
    await assign(sf, sid, x, y)
    await prio(sf, x, 5)
    await prio(sf, y, 5)
    for i in range(6):
        out = await scheduler.tick(sf, c, T0 + timedelta(seconds=5 * i))
        assert out["preempted"] == 0
    t = await turns(sf)
    assert len(t) == 1 and next(iter(t.values())).status == "active"


async def test_E_higher_priority_in_other_slot_is_not_a_victim(sf):
    c = cfg(cap=5)
    a, b = await biz(sf, "a"), await biz(sf, "b")
    s1 = await mk_slot(sf, T0 - H, T0 + 5 * H)
    s2 = await mk_slot(sf, T0 - H, T0 + 5 * H)
    await assign(sf, s1, a)
    await assign(sf, s2, b)
    await prio(sf, a, -100)  # b outranks a, but lives in another slot: not a victim
    for i in range(3):
        await scheduler.tick(sf, c, T0 + timedelta(seconds=5 * i))
    assert {r.status for r in (await turns(sf)).values()} == {"active"} and len(await turns(sf)) == 2


# ---------------- Phase 3: /priority validation ----------------

async def test_priority_empty_body_rejected_and_null_clears(sf, make_client):
    a = await biz(sf, "a")
    h = {"X-Admin-Token": "s"}
    cl = make_client([], SCHEDULER_ENABLED=True, SCHEDULER_ADMIN_TOKEN="s")
    url = "/admin/scheduler/businesses/a.com/priority"
    assert (await cl.post(url, json={"priority": 7}, headers=h)).status_code == 200
    assert (await cl.post(url, json={}, headers=h)).status_code == 422
    assert (await cl.post(url, json={"priority": 1000}, headers=h)).status_code == 422
    assert await scalar(sf, "SELECT priority FROM business_schedule WHERE business_id = :b", b=a) == 7  # untouched
    assert (await cl.post(url, json={"priority": None}, headers=h)).json()["priority"] == 0
