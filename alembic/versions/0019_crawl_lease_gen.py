"""crawl_queue.lease_gen: fencing token. Bumped on every lease, so a worker whose lease was recovered and re-granted
(even to itself) cannot write results for the older lease.

Additive: one column with a constant default (no table rewrite, existing rows untouched).

Revision ID: 0019
Revises: 0018
"""
from alembic import op

revision = "0019"
down_revision = "0018"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE crawl_queue ADD COLUMN lease_gen bigint NOT NULL DEFAULT 0")


def downgrade() -> None:
    op.execute("ALTER TABLE crawl_queue DROP COLUMN lease_gen")
