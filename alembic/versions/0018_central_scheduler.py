"""central scheduler: per-business priority/hold, slots, blocks, execution turns, event history

Additive only: new tables, nothing existing is altered, deleted or reset. Existing businesses are registered in
business_schedule (idempotent); the worker's first scheduler tick then grants turns. Turns are NOT created here.

Revision ID: 0018
Revises: 0017
"""
from alembic import op

revision = "0018"
down_revision = "0017"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for stmt in (
        """CREATE TABLE business_schedule (
          business_id integer PRIMARY KEY REFERENCES businesses(id) ON DELETE CASCADE,
          priority integer NOT NULL DEFAULT 0, held boolean NOT NULL DEFAULT false, hold_reason text,
          last_turn_ended_at timestamptz)""",
        """CREATE TABLE schedule_slots (
          id serial PRIMARY KEY, starts_at timestamptz NOT NULL, ends_at timestamptz NOT NULL, capacity integer NOT NULL,
          note text, created_at timestamptz NOT NULL DEFAULT now())""",
        """CREATE TABLE slot_assignments (
          id serial PRIMARY KEY, slot_id integer NOT NULL REFERENCES schedule_slots(id) ON DELETE CASCADE,
          business_id integer NOT NULL REFERENCES businesses(id) ON DELETE CASCADE, UNIQUE (slot_id, business_id))""",
        """CREATE INDEX ix_slot_assign_business ON slot_assignments (business_id)""",
        """CREATE TABLE schedule_blocks (
          id serial PRIMARY KEY, slot_id integer REFERENCES schedule_slots(id) ON DELETE CASCADE,
          starts_at timestamptz NOT NULL, ends_at timestamptz NOT NULL, note text)""",
        """CREATE TABLE execution_turns (
          id serial PRIMARY KEY, business_id integer NOT NULL REFERENCES businesses(id) ON DELETE CASCADE,
          slot_id integer REFERENCES schedule_slots(id) ON DELETE SET NULL, status varchar(10) NOT NULL, reason varchar(24),
          budget_s double precision NOT NULL, used_s double precision NOT NULL DEFAULT 0, stage varchar(12),
          started_at timestamptz NOT NULL, last_accounted_at timestamptz NOT NULL,
          paused_at timestamptz, resumed_at timestamptz, completed_at timestamptz)""",
        """CREATE UNIQUE INDEX uq_turn_open ON execution_turns (business_id) WHERE status IN ('active','draining','paused')""",
        """CREATE INDEX ix_turn_status ON execution_turns (status)""",
        """CREATE TABLE scheduler_events (
          id serial PRIMARY KEY, at timestamptz NOT NULL, business_id integer, turn_id integer, event varchar(24) NOT NULL,
          detail jsonb NOT NULL DEFAULT '{}'::jsonb)""",
        """CREATE INDEX ix_sched_event_business ON scheduler_events (business_id, id)""",
        """INSERT INTO business_schedule (business_id) SELECT id FROM businesses ON CONFLICT DO NOTHING""",
    ):  # asyncpg runs one statement per execute
        op.execute(stmt)


def downgrade() -> None:
    op.execute("DROP TABLE scheduler_events, execution_turns, schedule_blocks, slot_assignments, schedule_slots, business_schedule")
