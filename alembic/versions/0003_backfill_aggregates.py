"""backfill anchor_stats and business counters for data stored before 0002

Revision ID: 0003
Revises: 0002
"""
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        INSERT INTO anchor_stats (business_id, anchor, backlinks, dofollow, referring_domains)
        SELECT business_id, left(coalesce(nullif(btrim(anchor_text), ''), '(empty)'), 255) AS a,
               count(*), count(*) FILTER (WHERE NOT is_nofollow), count(DISTINCT source_domain)
        FROM backlink_records GROUP BY business_id, a
        ON CONFLICT (business_id, anchor) DO NOTHING
    """)
    op.execute("""
        UPDATE businesses b SET
            backlink_count = (SELECT count(*) FROM backlink_records WHERE business_id = b.id),
            referring_domain_count = (SELECT count(*) FROM referring_domains WHERE business_id = b.id),
            anchor_count = (SELECT count(*) FROM anchor_stats WHERE business_id = b.id)
    """)


def downgrade() -> None:
    pass  # derived data; nothing to undo
