"""Backlink removal needs repeated clean evidence; failed/dead pages are re-checked on a bounded schedule.

backlink_records: miss_count, first_missed_at, last_missed_at, last_verification_result (all nullable / default 0; no existing value changes).
crawl_queue: dead_count (consecutive 404/410), reverify_count (scheduled re-checks used). Both default 0.
Purely additive. Existing 'lost' rows stay lost; existing verification history is untouched.
Downgrade drops only these six columns.

Revision ID: 0027
Revises: 0026
"""
from alembic import op

revision = "0027"
down_revision = "0026"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS miss_count integer NOT NULL DEFAULT 0")
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS first_missed_at timestamptz")
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS last_missed_at timestamptz")
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS last_verification_result varchar(16)")
    op.execute("ALTER TABLE crawl_queue ADD COLUMN IF NOT EXISTS dead_count integer NOT NULL DEFAULT 0")
    op.execute("ALTER TABLE crawl_queue ADD COLUMN IF NOT EXISTS reverify_count integer NOT NULL DEFAULT 0")


def downgrade() -> None:
    for t, c in (("crawl_queue", "reverify_count"), ("crawl_queue", "dead_count"), ("backlink_records", "last_verification_result"),
                 ("backlink_records", "last_missed_at"), ("backlink_records", "first_missed_at"), ("backlink_records", "miss_count")):
        op.execute(f"ALTER TABLE {t} DROP COLUMN IF EXISTS {c}")
