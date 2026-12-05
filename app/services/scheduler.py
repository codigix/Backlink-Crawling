"""Central business scheduler. All state is in PostgreSQL (execution_turns & friends); any worker may run tick().

A business may do pipeline work (profile job, Keenable search, crawl lease) only while it holds an 'active' turn.
Yielding is cooperative: the scheduler marks the turn 'draining' (no NEW work is admitted), in-flight work finishes
under its existing leases, and only when nothing is in flight does the turn become paused/completed and release
capacity. Nothing is killed. Time is charged only while a turn is active/draining."""
import logging
from datetime import datetime

from sqlalchemy import text

from app.core.config import Settings
from app.core.logging import log
from app.services.sync_service import utcnow

logger = logging.getLogger(__name__)
LOCK = 7_001_001  # pg_advisory_xact_lock key: serialises allocation decisions across workers

# Does the business have anything the pipeline could do right now? (idle businesses must not hold capacity)
HAS_WORK = """(
  EXISTS (SELECT 1 FROM crawl_queue q WHERE q.business_id = {b} AND ((q.status IN ('pending','retry_wait') AND q.next_crawl_at <= :now
                                                                    AND NOT EXISTS (SELECT 1 FROM domain_throttle th WHERE th.domain = q.referring_domain  -- same 429 filter as lease():
                                                                                    AND th.blocked_until > :now))  -- throttled rows are not claimable work
                                                                   OR q.status IN ('leased','running')))
  OR EXISTS (SELECT 1 FROM pipeline_runs r WHERE r.business_id = {b} AND ((r.status = 'queued' AND r.run_after <= :now) OR r.status = 'running'))
  OR EXISTS (SELECT 1 FROM discovery_batches d JOIN pipeline_states p ON p.business_id = d.business_id  -- an unrun search needs a runnable loop (not ERROR / backoff);
             WHERE d.business_id = {b} AND d.status IN ('SEARCH_PENDING','SEARCHING') AND p.status = 'RUNNING'  -- CRAWLING batches are covered by their crawl rows
               AND (p.next_attempt_at IS NULL OR p.next_attempt_at <= :now))
  OR (CAST(:keen_ok AS boolean)  -- starting the next search needs Keenable daily budget; without it a business must not sit on a seat
      AND EXISTS (SELECT 1 FROM pipeline_states p WHERE p.business_id = {b} AND p.status IN ('RUNNING','EXHAUSTED')
                                                    AND (p.next_attempt_at IS NULL OR p.next_attempt_at <= :now))
      AND NOT EXISTS (SELECT 1 FROM discovery_batches d WHERE d.business_id = {b} AND d.status = 'CRAWLING'
                      AND EXISTS (SELECT 1 FROM crawl_queue q WHERE q.batch_id = d.id
                                  AND q.status IN ('pending','retry_wait','leased','running')))))"""
# last clause: an open batch whose crawl rows are all waiting (throttle/backoff) blocks the next search anyway; a finished one still needs completing

BLOCKED = """EXISTS (SELECT 1 FROM schedule_blocks k WHERE (k.slot_id IS NULL OR k.slot_id = {slot}) AND k.starts_at <= :now AND k.ends_at > :now)"""

# an active turn that is not inside a live slot although the admin assigned the business to one (slot over, or assigned after the turn began)
SLOT_STALE = """((t.slot_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM schedule_slots sl WHERE sl.id = t.slot_id AND sl.ends_at > :now))
   OR (t.slot_id IS NULL AND EXISTS (SELECT 1 FROM slot_assignments a JOIN schedule_slots sl ON sl.id = a.slot_id WHERE a.business_id = t.business_id)))"""

# nothing of this business is in flight (expired leases do not count: the existing recovery code reclaims those rows)
QUIESCENT = """NOT EXISTS (SELECT 1 FROM crawl_queue q WHERE q.business_id = t.business_id AND q.status IN ('leased','running') AND q.lease_expires_at > :now)
  AND NOT EXISTS (SELECT 1 FROM discovery_batches d WHERE d.business_id = t.business_id AND d.status = 'SEARCHING' AND d.lease_expires_at > :now)
  AND NOT EXISTS (SELECT 1 FROM pipeline_runs r WHERE r.business_id = t.business_id AND r.status = 'running' AND r.lease_expires_at > :now)"""


def gate_sql(business_col: str) -> str:
    """SQL predicate other modules AND into their claim queries: the business holds an active turn."""
    return f"EXISTS (SELECT 1 FROM execution_turns _t WHERE _t.business_id = {business_col} AND _t.status = 'active')"


async def is_active(sf, settings: Settings, business_id: int) -> bool:
    if not settings.scheduler_enabled:
        return True
    async with sf() as s:
        return (await s.execute(text(f"SELECT {gate_sql(':b')}"), {"b": business_id})).scalar_one()


async def _event(s, now, business_id, turn_id, event, **detail) -> None:
    import json
    await s.execute(text("INSERT INTO scheduler_events (at, business_id, turn_id, event, detail) VALUES (:a, :b, :t, :e, CAST(:d AS jsonb))"),
                    {"a": now, "b": business_id, "t": turn_id, "e": event, "d": json.dumps(detail, default=str)})


async def on_worker_start(sf, now: datetime | None = None) -> None:
    """A (re)starting worker re-anchors the accounting clock: time while no worker ran is not execution time.
    shortcut: with other workers alive this drops at most their last un-accounted tick (under-charge, never over-charge)."""
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE execution_turns SET last_accounted_at = :n WHERE status IN ('active','draining')"), {"n": now or utcnow()})


async def tick(sf, settings: Settings, now: datetime | None = None) -> dict:
    """One scheduling round (one short transaction, no network I/O). Returns counters for logging/tests."""
    now = now or utcnow()
    out = {"started": 0, "resumed": 0, "draining": 0, "yielded": 0, "preempted": 0}
    async with sf() as s, s.begin():
        await s.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": LOCK})
        await s.execute(text("INSERT INTO business_schedule (business_id) SELECT id FROM businesses ON CONFLICT DO NOTHING"))  # old + new businesses
        keen_ok = (await s.execute(text("SELECT count(*) FROM discovery_batches WHERE started_at >= date_trunc('day', CAST(:n AS timestamptz))"),
                                   {"n": now})).scalar_one() < settings.keenable_daily_request_limit  # same count the coordinator enforces
        # 1. charge elapsed time to turns that held capacity since the last tick (restart-safe: the clock is the DB row)
        await s.execute(text("""UPDATE execution_turns SET used_s = used_s + LEAST(GREATEST(EXTRACT(EPOCH FROM (CAST(:now AS timestamptz) - last_accounted_at)), 0), :cap),
                                last_accounted_at = :now WHERE status IN ('active','draining')"""),
                        {"now": now, "cap": settings.scheduler_max_accrual_gap_seconds})
        await s.execute(text("""UPDATE execution_turns t SET stage = CASE
              WHEN EXISTS (SELECT 1 FROM pipeline_runs r WHERE r.business_id = t.business_id AND r.status IN ('queued','running')) THEN 'profile'
              WHEN EXISTS (SELECT 1 FROM discovery_batches d WHERE d.business_id = t.business_id AND d.status IN ('SEARCH_PENDING','SEARCHING')) THEN 'search'
              WHEN EXISTS (SELECT 1 FROM crawl_queue q WHERE q.business_id = t.business_id AND q.status IN ('pending','leased','running','retry_wait')) THEN 'crawl'
              ELSE 'idle' END WHERE status IN ('active','draining')"""))
        # 2. turns whose in-flight work is done release their capacity
        done = (await s.execute(text(f"""UPDATE execution_turns t SET paused_at = :now,
                  status = CASE WHEN reason IN ('TIME_SLICE_EXPIRED','IDLE') THEN 'completed' ELSE 'paused' END,
                  completed_at = CASE WHEN reason IN ('TIME_SLICE_EXPIRED','IDLE') THEN CAST(:now AS timestamptz) END
                WHERE status = 'draining' AND {QUIESCENT} RETURNING t.id, t.business_id, t.status, t.reason, t.used_s"""), {"now": now})).all()
        for tid, bid, st, why, used in done:
            await s.execute(text("UPDATE business_schedule SET last_turn_ended_at = :now WHERE business_id = :b"), {"now": now, "b": bid})
            await _event(s, now, bid, tid, "TURN_" + st.upper(), reason=why, used_s=used)
        out["yielded"] = len(done)
        # 3. enforce: budget used up, admin hold, block, slot window over, nothing left to do -> ask the turn to drain
        drain = (await s.execute(text(f"""UPDATE execution_turns t SET status = 'draining', reason = CASE
                  WHEN EXISTS (SELECT 1 FROM business_schedule bs WHERE bs.business_id = t.business_id AND bs.held) THEN 'ADMIN_PAUSED'
                  WHEN {BLOCKED.format(slot='t.slot_id')} THEN 'ADMIN_BLOCKED'
                  WHEN {SLOT_STALE} THEN 'SCHEDULE_WAIT'
                  WHEN t.used_s >= t.budget_s THEN 'TIME_SLICE_EXPIRED'
                  ELSE 'IDLE' END
                WHERE status = 'active' AND (
                  t.used_s >= t.budget_s
                  OR EXISTS (SELECT 1 FROM business_schedule bs WHERE bs.business_id = t.business_id AND bs.held)
                  OR {BLOCKED.format(slot='t.slot_id')}
                  OR {SLOT_STALE}
                  OR NOT {HAS_WORK.format(b='t.business_id')})
                RETURNING t.id, t.business_id, t.reason"""), {"now": now, "keen_ok": keen_ok})).all()
        for tid, bid, why in drain:
            await _event(s, now, bid, tid, "DRAIN_REQUESTED", reason=why)
        out["draining"] = len(drain)
        # 4. hand out free capacity: priority first, then least-recently-served (round-robin among equals)
        if not (await s.execute(text(f"SELECT {BLOCKED.format(slot='NULL')}"), {"now": now})).scalar_one():
            await _allocate(s, settings, now, out, keen_ok)
    if any(out.values()):
        log(logger, "scheduler tick", **out)
    return out


async def _allocate(s, settings: Settings, now: datetime, out: dict, keen_ok: bool) -> None:
    held = (await s.execute(text("SELECT count(*) FROM execution_turns WHERE status IN ('active','draining')"))).scalar_one()
    cands = (await s.execute(text(f"""
        SELECT bs.business_id, bs.priority, t.id AS paused_turn FROM business_schedule bs
        LEFT JOIN execution_turns t ON t.business_id = bs.business_id AND t.status = 'paused'
        WHERE NOT bs.held AND NOT EXISTS (SELECT 1 FROM execution_turns a WHERE a.business_id = bs.business_id AND a.status IN ('active','draining'))
          AND {HAS_WORK.format(b='bs.business_id')}
        ORDER BY bs.priority DESC, bs.last_turn_ended_at NULLS FIRST, bs.business_id"""), {"now": now, "keen_ok": keen_ok})).all()
    if not cands:
        return
    slots = (await s.execute(text(f"""SELECT sl.id, sl.capacity, sl.starts_at <= :now AND sl.ends_at > :now AS open_now,
              {BLOCKED.format(slot='sl.id')} AS blocked, (SELECT count(*) FROM execution_turns x WHERE x.slot_id = sl.id AND x.status IN ('active','draining')) AS running,
              ARRAY(SELECT a.business_id FROM slot_assignments a WHERE a.slot_id = sl.id) AS members
            FROM schedule_slots sl WHERE sl.ends_at > :now ORDER BY sl.starts_at, sl.id"""), {"now": now})).all()
    running = {r.id: r.running for r in slots}
    assigned = set((await s.execute(text("SELECT DISTINCT business_id FROM slot_assignments"))).scalars().all())  # includes ended slots
    waiting = []  # eligible but no capacity: candidates for preemption
    slot_waiting = []  # eligible, assigned, but every open slot of theirs is full: candidates for in-slot preemption
    for bid, prio, paused_turn in cands:
        mine = [sl for sl in slots if bid in sl.members]
        slot_id = None
        if mine:  # an explicit assignment is authoritative: run only inside an open, unblocked, non-full assigned slot
            ok = [sl for sl in mine if sl.open_now and not sl.blocked and running[sl.id] < sl.capacity]
            if not ok:
                full = {sl.id for sl in mine if sl.open_now and not sl.blocked and running[sl.id] >= sl.capacity}
                if full:
                    slot_waiting.append((bid, prio, full))
                continue  # SCHEDULE_WAIT: its slot is not open (yet), blocked or full; costs no execution time
            slot_id = ok[0].id
        elif bid in assigned:
            continue  # SCHEDULE_WAIT: assigned only to slots that already ended; never falls back to unrestricted running
        if held >= settings.scheduler_max_active_businesses:
            waiting.append((bid, prio))
            continue
        if paused_turn:
            await s.execute(text("""UPDATE execution_turns SET status = 'active', reason = NULL, slot_id = :sl, resumed_at = :now, last_accounted_at = :now
                                    WHERE id = :t"""), {"sl": slot_id, "now": now, "t": paused_turn})
            await _event(s, now, bid, paused_turn, "TURN_RESUMED")
            out["resumed"] += 1
        else:
            tid = (await s.execute(text("""INSERT INTO execution_turns (business_id, slot_id, status, budget_s, started_at, last_accounted_at)
                                           VALUES (:b, :sl, 'active', :bud, :now, :now) RETURNING id"""),
                                   {"b": bid, "sl": slot_id, "bud": settings.scheduler_turn_seconds, "now": now})).scalar_one()
            await _event(s, now, bid, tid, "TURN_STARTED", budget_s=settings.scheduler_turn_seconds, slot_id=slot_id)
            out["started"] += 1
        held += 1
        if slot_id:
            running[slot_id] += 1
    # 5. preemption: only a strictly higher priority displaces running work, and only as many turns as are needed
    if not waiting and not slot_waiting:
        return
    inflight = (await s.execute(text("SELECT count(*) FROM execution_turns WHERE status = 'draining'"))).scalar_one()  # will free capacity by itself
    victims = (await s.execute(text("""SELECT t.id, t.business_id, t.slot_id, bs.priority FROM execution_turns t JOIN business_schedule bs USING (business_id)
                                       WHERE t.status = 'active' ORDER BY bs.priority, t.used_s DESC, t.id"""))).all()
    draining_in = {r[0]: r[1] for r in (await s.execute(text(
        "SELECT slot_id, count(*) FROM execution_turns WHERE status = 'draining' AND slot_id IS NOT NULL GROUP BY 1"))).all()}
    for bid, prio, full in slot_waiting:  # a full slot: only a lower-priority turn of that same slot is asked to drain
        free = next((sid for sid in full if draining_in.get(sid)), None)
        if free is not None:
            draining_in[free] -= 1  # a turn of this slot is already draining and will hand the seat over
            continue
        v = next((v for v in victims if v.slot_id in full and v.priority < prio), None)
        if v is None:
            continue
        victims.remove(v)
        await _preempt(s, now, v, bid, prio, out)
    for bid, prio in waiting:
        if inflight > 0:
            inflight -= 1
            continue
        v = next((v for v in victims if v.priority < prio), None)
        if v is None:
            break
        victims.remove(v)
        await _preempt(s, now, v, bid, prio, out)


async def _preempt(s, now, v, by_bid: int, by_prio: int, out: dict) -> None:
    await s.execute(text("UPDATE execution_turns SET status = 'draining', reason = 'PREEMPTED' WHERE id = :t AND status = 'active'"), {"t": v.id})
    await _event(s, now, v.business_id, v.id, "PREEMPTED", by_business_id=by_bid, by_priority=by_prio)
    out["preempted"] += 1
