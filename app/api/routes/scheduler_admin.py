"""Admin control of the central scheduler. Every route needs `X-Admin-Token` == SCHEDULER_ADMIN_TOKEN; with no token configured they all refuse."""
import json
import secrets
from datetime import datetime
from typing import Annotated
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field, model_validator
from sqlalchemy import text

from app.api.deps import get_session_factory, get_settings
from app.core.config import Settings
from app.services.backlink_service import resolve_business
from app.services.sync_service import utcnow


def require_admin(settings: Annotated[Settings, Depends(get_settings)], x_admin_token: Annotated[str | None, Header()] = None) -> None:
    tok = settings.scheduler_admin_token.get_secret_value() if settings.scheduler_admin_token else ""
    if not tok:
        raise HTTPException(403, "scheduler admin is disabled: set SCHEDULER_ADMIN_TOKEN")
    if not x_admin_token or not secrets.compare_digest(x_admin_token, tok):
        raise HTTPException(401, "bad or missing X-Admin-Token")


router = APIRouter(prefix="/admin/scheduler", tags=["scheduler"], dependencies=[Depends(require_admin)])


class Window(BaseModel):
    starts_at: datetime
    ends_at: datetime

    @model_validator(mode="after")
    def _ordered(self):
        if self.ends_at <= self.starts_at:
            raise ValueError("ends_at must be after starts_at")
        return self

    def localized(self, tz: str):  # naive input is read in SCHEDULER_TIMEZONE (zoneinfo handles DST); aware input is kept
        z = ZoneInfo(tz)
        return [d if d.tzinfo else d.replace(tzinfo=z) for d in (self.starts_at, self.ends_at)]


class SlotIn(Window):
    capacity: int = Field(ge=1)
    note: str | None = None


class SlotPatch(BaseModel):
    starts_at: datetime | None = None
    ends_at: datetime | None = None
    capacity: int | None = Field(None, ge=1)
    note: str | None = None


class AssignIn(BaseModel):
    domains: list[str] = Field(min_length=1)


class BlockIn(Window):
    slot_id: int | None = None  # None = block everything
    note: str | None = None


class PriorityIn(BaseModel):
    priority: int | None = Field(..., ge=-100, le=100)  # required: an explicit null clears the override, a missing field is a 422


async def _event(s, business_id, event, **detail):
    await s.execute(text("INSERT INTO scheduler_events (at, business_id, event, detail) VALUES (:a, :b, :e, CAST(:d AS jsonb))"),
                    {"a": utcnow(), "b": business_id, "e": event, "d": json.dumps(detail, default=str)})


async def _bid(s, domain: str) -> int:
    b = await resolve_business(s, domain)
    await s.execute(text("INSERT INTO business_schedule (business_id) VALUES (:b) ON CONFLICT DO NOTHING"), {"b": b.id})
    return b.id


def _rows(res):
    return [dict(r._mapping) for r in res]


@router.get("", summary="Capacity, running turns and slot utilisation.")
async def overview(settings: Annotated[Settings, Depends(get_settings)], sf=Depends(get_session_factory)):
    async with sf() as s:
        turns = _rows(await s.execute(text("""SELECT t.id, b.normalized_domain AS domain, t.status, t.reason, t.stage, t.slot_id, t.used_s,
                  t.budget_s - t.used_s AS remaining_s FROM execution_turns t JOIN businesses b ON b.id = t.business_id
                  WHERE t.status IN ('active','draining','paused') ORDER BY t.id""")))
        slots = _rows(await s.execute(text("""SELECT sl.*, (SELECT count(*) FROM slot_assignments a WHERE a.slot_id = sl.id) AS assigned,
                  (SELECT count(*) FROM execution_turns t WHERE t.slot_id = sl.id AND t.status IN ('active','draining')) AS running
                  FROM schedule_slots sl ORDER BY starts_at""")))
        blocks = _rows(await s.execute(text("SELECT * FROM schedule_blocks WHERE ends_at > now() ORDER BY starts_at")))
    running = sum(t["status"] in ("active", "draining") for t in turns)
    cap = settings.scheduler_max_active_businesses
    return {"capacity": cap, "running": running, "available": max(cap - running, 0), "turn_seconds": settings.scheduler_turn_seconds,
            "turns": turns, "slots": slots, "blocks": blocks}


@router.get("/businesses", summary="Every business: priority, hold, current/last turn and remaining time.")
async def businesses(sf=Depends(get_session_factory)):
    async with sf() as s:
        return _rows(await s.execute(text("""SELECT b.normalized_domain AS domain, coalesce(bs.priority, 0) AS priority, coalesce(bs.held, false) AS held,
              bs.hold_reason, t.status AS turn_status, t.reason AS turn_reason, t.stage, t.used_s, t.budget_s - t.used_s AS remaining_s,
              bs.last_turn_ended_at, ps.status AS pipeline_status,
              ARRAY(SELECT a.slot_id FROM slot_assignments a WHERE a.business_id = b.id) AS slot_ids
            FROM businesses b LEFT JOIN business_schedule bs ON bs.business_id = b.id
            LEFT JOIN execution_turns t ON t.business_id = b.id AND t.status IN ('active','draining','paused')
            LEFT JOIN pipeline_states ps ON ps.business_id = b.id ORDER BY b.id""")))


@router.get("/businesses/{domain:path}/turns", summary="Execution history of one business (turns + scheduler events).")
async def history(domain: str, sf=Depends(get_session_factory)):
    async with sf() as s:
        b = await resolve_business(s, domain)
        turns = _rows(await s.execute(text("SELECT * FROM execution_turns WHERE business_id = :b ORDER BY id DESC LIMIT 100"), {"b": b.id}))
        events = _rows(await s.execute(text("SELECT * FROM scheduler_events WHERE business_id = :b ORDER BY id DESC LIMIT 200"), {"b": b.id}))
    return {"domain": b.normalized_domain, "turns": turns, "events": events}


@router.post("/businesses/{domain:path}/priority", summary="Set (or clear with null) the priority override. A positive value is an EXCLUSIVE request: one owner at a time "
             "(priority DESC, request time, id); every other business drains and stays paused until the owner finishes.")
async def set_priority(domain: str, body: PriorityIn, sf=Depends(get_session_factory)):
    async with sf() as s, s.begin():
        bid = await _bid(s, domain)
        # request time only moves when the request is new (value changed / previous request finished); a repeat POST never queue-jumps. The scheduler tick does the handoff.
        await s.execute(text("""UPDATE business_schedule SET priority = :p, priority_done_at = NULL,
                                priority_set_at = CASE WHEN :p <= 0 THEN NULL
                                                       WHEN priority IS DISTINCT FROM :p OR priority_done_at IS NOT NULL OR priority_set_at IS NULL THEN CAST(:now AS timestamptz)
                                                       ELSE priority_set_at END
                                WHERE business_id = :b"""), {"p": body.priority or 0, "b": bid, "now": utcnow()})
        await _event(s, bid, "PRIORITY_SET", priority=body.priority or 0)
    return {"domain": domain, "priority": body.priority or 0}


@router.post("/businesses/{domain:path}/pause", summary="Hold the business: it yields safely and is never auto-scheduled until /resume.")
async def pause(domain: str, sf=Depends(get_session_factory)):
    async with sf() as s, s.begin():
        bid = await _bid(s, domain)
        await s.execute(text("UPDATE business_schedule SET held = true, hold_reason = 'admin' WHERE business_id = :b"), {"b": bid})
        await _event(s, bid, "HELD")
    return {"domain": domain, "held": True}


@router.post("/businesses/{domain:path}/resume", summary="Release the hold; the next scheduler tick may grant a turn.")
async def resume(domain: str, sf=Depends(get_session_factory)):
    async with sf() as s, s.begin():
        bid = await _bid(s, domain)
        await s.execute(text("UPDATE business_schedule SET held = false, hold_reason = NULL WHERE business_id = :b"), {"b": bid})
        await _event(s, bid, "UNHELD")
    return {"domain": domain, "held": False}


@router.post("/slots", status_code=201)
async def create_slot(body: SlotIn, settings: Annotated[Settings, Depends(get_settings)], sf=Depends(get_session_factory)):
    a, b = body.localized(settings.scheduler_timezone)
    async with sf() as s, s.begin():
        sid = (await s.execute(text("INSERT INTO schedule_slots (starts_at, ends_at, capacity, note) VALUES (:a, :b, :c, :n) RETURNING id"),
                               {"a": a, "b": b, "c": body.capacity, "n": body.note})).scalar_one()
    return {"id": sid}


@router.patch("/slots/{slot_id}")
async def patch_slot(slot_id: int, body: SlotPatch, settings: Annotated[Settings, Depends(get_settings)], sf=Depends(get_session_factory)):
    z = ZoneInfo(settings.scheduler_timezone)
    vals = {k: (v.replace(tzinfo=z) if isinstance(v, datetime) and not v.tzinfo else v) for k, v in body.model_dump(exclude_unset=True).items()}
    if not vals:
        raise HTTPException(422, "nothing to change")
    async with sf() as s, s.begin():
        cur = (await s.execute(text("SELECT starts_at, ends_at FROM schedule_slots WHERE id = :i FOR UPDATE"), {"i": slot_id})).one_or_none()
        if cur is None:
            raise HTTPException(404, "slot not found")
        if vals.get("ends_at", cur.ends_at) <= vals.get("starts_at", cur.starts_at):
            raise HTTPException(422, "ends_at must be after starts_at")
        await s.execute(text("UPDATE schedule_slots SET " + ", ".join(f"{k} = :{k}" for k in vals) + " WHERE id = :id"), {**vals, "id": slot_id})
    return {"id": slot_id, **{k: str(v) for k, v in vals.items()}}


@router.post("/slots/{slot_id}/assign", summary="Assign businesses to a slot (they then run only inside assigned, unblocked slots).")
async def assign(slot_id: int, body: AssignIn, sf=Depends(get_session_factory)):
    async with sf() as s, s.begin():
        if (await s.execute(text("SELECT 1 FROM schedule_slots WHERE id = :i"), {"i": slot_id})).first() is None:
            raise HTTPException(404, "slot not found")
        for d in body.domains:
            bid = await _bid(s, d)
            await s.execute(text("INSERT INTO slot_assignments (slot_id, business_id) VALUES (:s, :b) ON CONFLICT DO NOTHING"), {"s": slot_id, "b": bid})
            await _event(s, bid, "ASSIGNED", slot_id=slot_id)
    return {"slot_id": slot_id, "assigned": body.domains}


@router.delete("/slots/{slot_id}/assign/{domain:path}", summary="Remove an assignment (a business with none runs automatically 24/7).")
async def unassign(slot_id: int, domain: str, sf=Depends(get_session_factory)):
    async with sf() as s, s.begin():
        bid = await _bid(s, domain)
        await s.execute(text("DELETE FROM slot_assignments WHERE slot_id = :s AND business_id = :b"), {"s": slot_id, "b": bid})
        await _event(s, bid, "UNASSIGNED", slot_id=slot_id)
    return {"slot_id": slot_id, "unassigned": domain}


@router.post("/blocks", status_code=201, summary="Block a time range (all work, or one slot). Assignments move to the next free slot.")
async def create_block(body: BlockIn, settings: Annotated[Settings, Depends(get_settings)], sf=Depends(get_session_factory)):
    a, b = body.localized(settings.scheduler_timezone)
    async with sf() as s, s.begin():
        if body.slot_id is not None and (await s.execute(text("SELECT 1 FROM schedule_slots WHERE id = :i"), {"i": body.slot_id})).first() is None:
            raise HTTPException(404, "slot not found")
        bid = (await s.execute(text("INSERT INTO schedule_blocks (slot_id, starts_at, ends_at, note) VALUES (:s, :a, :b, :n) RETURNING id"),
                               {"s": body.slot_id, "a": a, "b": b, "n": body.note})).scalar_one()
        moved = await _reschedule_assignments(s, body.slot_id, a, b)
    return {"id": bid, "rescheduled": moved}  # running businesses yield on the next scheduler tick (state kept, budget kept)


async def _reschedule_assignments(s, slot_id, a, b) -> int:
    """Move assignments of every slot the block covers to the next slot that starts after it and is not itself blocked.
    No such slot: the assignment stays (the business waits, nothing is lost); held businesses are never moved."""
    hit = (await s.execute(text("""SELECT id, ends_at FROM schedule_slots WHERE ((CAST(:sl AS integer) IS NULL AND starts_at < :b AND ends_at > :a) OR id = :sl)"""),
                           {"sl": slot_id, "a": a, "b": b})).all()
    moved = 0
    for sid, _ in hit:
        nxt = (await s.execute(text("""SELECT n.id FROM schedule_slots n WHERE n.id <> ALL(:hit) AND n.starts_at >= :b
              AND NOT EXISTS (SELECT 1 FROM schedule_blocks k WHERE (k.slot_id IS NULL OR k.slot_id = n.id) AND k.starts_at < n.ends_at AND k.ends_at > n.starts_at)
              ORDER BY n.starts_at, n.id LIMIT 1"""), {"hit": [h[0] for h in hit], "b": b})).scalar_one_or_none()
        if nxt is None:
            continue
        rows = (await s.execute(text("""DELETE FROM slot_assignments a USING business_schedule bs WHERE a.slot_id = :s AND bs.business_id = a.business_id AND NOT bs.held
                                        RETURNING a.business_id"""), {"s": sid})).scalars().all()
        for bid in rows:
            await s.execute(text("INSERT INTO slot_assignments (slot_id, business_id) VALUES (:n, :b) ON CONFLICT DO NOTHING"), {"n": nxt, "b": bid})
            await _event(s, bid, "RESCHEDULED", from_slot=sid, to_slot=nxt)
        moved += len(rows)
    return moved


@router.delete("/blocks/{block_id}")
async def delete_block(block_id: int, sf=Depends(get_session_factory)):
    async with sf() as s, s.begin():
        if (await s.execute(text("DELETE FROM schedule_blocks WHERE id = :i RETURNING id"), {"i": block_id})).first() is None:
            raise HTTPException(404, "block not found")
    return {"deleted": block_id}
