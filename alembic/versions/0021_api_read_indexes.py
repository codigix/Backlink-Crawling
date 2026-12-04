"""Two covering indexes for GET /discovery/pipeline/{domain}/status (EXPLAIN-validated on 1.5M backlinks: 1163 ms -> 15 ms and
133 ms -> 2 ms for the two aggregates that scanned the whole business). Additive only; built CONCURRENTLY (no write lock)."""
from alembic import op

revision = "0021"
down_revision = "0020"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_backlink_business_status ON backlink_records (business_id, status)")
        op.execute("CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_crawl_business_nonverify ON crawl_queue (business_id) "
                   "WHERE provider <> 'verification'")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_crawl_business_nonverify")
        op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_backlink_business_status")
