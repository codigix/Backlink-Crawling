"""Phase 1 follow-up: last verification outcome is traceable, and 'lost' pages are re-checked on a long bounded schedule.

backlink_records: last_verification_at (when last_verification_result was set), last_verification_state (the page_state behind it).
crawl_queue: lost_recheck_count (long-term re-checks used for pages that hold 'lost' backlinks).
Purely additive (nullable / default 0); no existing value changes. Downgrade drops only these three columns.

Revision ID: 0028
Revises: 0027
"""
from alembic import op

revision = "0028"
down_revision = "0027"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS last_verification_at timestamptz")
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS last_verification_state varchar(28)")
    op.execute("ALTER TABLE crawl_queue ADD COLUMN IF NOT EXISTS lost_recheck_count integer NOT NULL DEFAULT 0")


def downgrade() -> None:
    op.execute("ALTER TABLE crawl_queue DROP COLUMN IF EXISTS lost_recheck_count")
    op.execute("ALTER TABLE backlink_records DROP COLUMN IF EXISTS last_verification_state")
    op.execute("ALTER TABLE backlink_records DROP COLUMN IF EXISTS last_verification_at")
