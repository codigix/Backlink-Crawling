"""Exclusive admin priority: owner marker + request ordering on business_schedule, drain start on execution_turns.

Additive only (nullable columns, one partial unique index that allows at most one exclusive owner).

Revision ID: 0025
Revises: 0024
"""
from alembic import op

revision = "0025"
down_revision = "0024"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE business_schedule ADD COLUMN priority_set_at timestamptz")
    op.execute("ALTER TABLE business_schedule ADD COLUMN priority_done_at timestamptz")
    op.execute("ALTER TABLE business_schedule ADD COLUMN exclusive_since timestamptz")
    op.execute("ALTER TABLE execution_turns ADD COLUMN drain_started_at timestamptz")
    # existing non-zero priorities keep their request, ordered by business id until the admin sets them again
    op.execute("UPDATE business_schedule SET priority_set_at = now() WHERE priority > 0")
    op.execute("CREATE UNIQUE INDEX uq_exclusive_owner ON business_schedule ((true)) WHERE exclusive_since IS NOT NULL")


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS uq_exclusive_owner")
    op.execute("ALTER TABLE execution_turns DROP COLUMN IF EXISTS drain_started_at")
    op.execute("ALTER TABLE business_schedule DROP COLUMN IF EXISTS exclusive_since")
    op.execute("ALTER TABLE business_schedule DROP COLUMN IF EXISTS priority_done_at")
    op.execute("ALTER TABLE business_schedule DROP COLUMN IF EXISTS priority_set_at")
