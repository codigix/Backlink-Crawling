"""manual_backlink_candidates.last_checked_at: lets reconciliation rotate through unresolved candidates instead of
re-reading the same oldest 2,000 forever (starvation of newer, resolvable ones).

Additive only: one nullable column + one partial index.

Revision ID: 0023
Revises: 0022
"""
from alembic import op

revision = "0023"
down_revision = "0022"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE manual_backlink_candidates ADD COLUMN last_checked_at timestamptz")
    op.execute("""CREATE INDEX ix_manual_candidate_recheck ON manual_backlink_candidates (last_checked_at NULLS FIRST, id)
                  WHERE business_id IS NULL OR target_url IS NULL""")


def downgrade() -> None:
    op.execute("DROP INDEX ix_manual_candidate_recheck")
    op.execute("ALTER TABLE manual_backlink_candidates DROP COLUMN last_checked_at")
