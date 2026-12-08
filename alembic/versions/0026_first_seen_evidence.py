"""first_seen = evidence-backed link date (nullable); detection time stays in created_at.

Before: crawlers, providers and manual submissions stored their own ingest time in first_seen. A first_seen that is within 5 minutes of
the row's created_at (or later) IS the ingest time, not a link date: it becomes NULL (created_at already holds it, last_seen / 
first_verified_at / backlink_sources are untouched; no row is deleted). Older values are real provider dates and are kept, tagged 'provider'.
Idempotent: re-running changes nothing. Downgrade restores NOT NULL, filling NULLs from first_verified_at / created_at (the original ingest times).

Revision ID: 0026
Revises: 0025
"""
from alembic import op

revision = "0026"
down_revision = "0025"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE backlink_records ALTER COLUMN first_seen DROP NOT NULL")
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS first_seen_source varchar(32)")
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS first_seen_after timestamptz")
    op.execute("ALTER TABLE backlink_records ADD COLUMN IF NOT EXISTS history_next_check_at timestamptz")
    op.execute("""UPDATE backlink_records SET first_seen = NULL
                  WHERE first_seen_source IS NULL AND first_seen IS NOT NULL AND first_seen >= created_at - interval '5 minutes'""")
    op.execute("UPDATE backlink_records SET first_seen_source = 'provider' WHERE first_seen_source IS NULL AND first_seen IS NOT NULL")


def downgrade() -> None:
    op.execute("UPDATE backlink_records SET first_seen = coalesce(first_verified_at, created_at) WHERE first_seen IS NULL")
    op.execute("ALTER TABLE backlink_records ALTER COLUMN first_seen SET NOT NULL")
    op.execute("ALTER TABLE backlink_records DROP COLUMN IF EXISTS history_next_check_at")
    op.execute("ALTER TABLE backlink_records DROP COLUMN IF EXISTS first_seen_after")
    op.execute("ALTER TABLE backlink_records DROP COLUMN IF EXISTS first_seen_source")
