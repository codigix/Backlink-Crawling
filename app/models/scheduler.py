from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class BusinessSchedule(Base):
    """One row per business (created automatically by the scheduler tick): admin priority override + hold flag."""

    __tablename__ = "business_schedule"
    __table_args__ = (Index("uq_exclusive_owner", text("(true)"), unique=True, postgresql_where=text("exclusive_since IS NOT NULL")),)  # at most one owner, enforced by PostgreSQL

    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"), primary_key=True)
    priority: Mapped[int] = mapped_column(Integer, default=0, server_default="0")  # higher wins; 0 = normal
    held: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))  # admin pause/hold: never auto-scheduled
    hold_reason: Mapped[str | None] = mapped_column(Text)
    last_turn_ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # round-robin fairness among equals
    # Exclusive priority (migration 0025). priority > 0 is a request; the scheduler grants it to ONE business at a time:
    # order = priority DESC, priority_set_at ASC, business_id ASC. exclusive_since IS NOT NULL marks the single current owner.
    priority_set_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    priority_done_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # request finished (done/failed/budget): no longer exclusive
    exclusive_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ScheduleSlot(Base):
    __tablename__ = "schedule_slots"

    id: Mapped[int] = mapped_column(primary_key=True)
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    capacity: Mapped[int] = mapped_column(Integer)  # max businesses running in this slot at once
    note: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=text("now()"))


class SlotAssignment(Base):
    __tablename__ = "slot_assignments"
    __table_args__ = (UniqueConstraint("slot_id", "business_id"), Index("ix_slot_assign_business", "business_id"))

    id: Mapped[int] = mapped_column(primary_key=True)
    slot_id: Mapped[int] = mapped_column(ForeignKey("schedule_slots.id", ondelete="CASCADE"))
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))


class ScheduleBlock(Base):
    """Blocked range. slot_id NULL = nothing runs; otherwise only that slot is blocked."""

    __tablename__ = "schedule_blocks"

    id: Mapped[int] = mapped_column(primary_key=True)
    slot_id: Mapped[int | None] = mapped_column(ForeignKey("schedule_slots.id", ondelete="CASCADE"))
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    note: Mapped[str | None] = mapped_column(Text)


class ExecutionTurn(Base):
    """A business's turn of active processing time. Survives pause/restart; used_s only grows while status is active/draining."""

    __tablename__ = "execution_turns"
    __table_args__ = (
        Index("uq_turn_open", "business_id", unique=True, postgresql_where=text("status IN ('active','draining','paused')")),  # one open turn per business
        Index("ix_turn_status", "status"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    business_id: Mapped[int] = mapped_column(ForeignKey("businesses.id", ondelete="CASCADE"))
    slot_id: Mapped[int | None] = mapped_column(ForeignKey("schedule_slots.id", ondelete="SET NULL"))
    status: Mapped[str] = mapped_column(String(10))  # active | draining (yield requested, finishing in-flight work) | paused | completed
    reason: Mapped[str | None] = mapped_column(String(24))  # PREEMPTED | TIME_SLICE_EXPIRED | ADMIN_BLOCKED | ADMIN_PAUSED | SCHEDULE_WAIT | IDLE
    budget_s: Mapped[float] = mapped_column(Float)
    used_s: Mapped[float] = mapped_column(Float, default=0, server_default="0")
    stage: Mapped[str | None] = mapped_column(String(12))  # profile | search | crawl | idle
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_accounted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    paused_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    drain_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # bounds how long in-flight work may keep renewing leases
    resumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SchedulerEvent(Base):
    __tablename__ = "scheduler_events"
    __table_args__ = (Index("ix_sched_event_business", "business_id", "id"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    business_id: Mapped[int | None] = mapped_column(Integer)  # no FK: history outlives a deleted business
    turn_id: Mapped[int | None] = mapped_column(Integer)
    event: Mapped[str] = mapped_column(String(24))
    detail: Mapped[dict] = mapped_column(JSONB, default=dict, server_default=text("'{}'::jsonb"))
