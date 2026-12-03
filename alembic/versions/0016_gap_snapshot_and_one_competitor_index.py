"""backlink-gap read model: per-business ranked snapshot (all competitors) + index serving the one-competitor gap in rank order

Additive only: two new tables and one new index. No existing table is rewritten, no data is touched. The index is built CONCURRENTLY
(no write lock on competitor_referring_domains); the snapshot tables start empty and are filled by the first gap read.

Revision ID: 0016
Revises: 0015
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

revision = "0016"
down_revision = "0015"
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "business_gap_snapshots",
        sa.Column("business_id", sa.Integer(), sa.ForeignKey("businesses.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("revision", sa.Integer(), nullable=False), sa.Column("signature", sa.String(64), nullable=False),
        sa.Column("total_rows", sa.Integer(), nullable=False), sa.Column("computed_at", TS, nullable=False))
    op.create_table(
        "business_gap_rows",
        sa.Column("business_id", sa.Integer(), sa.ForeignKey("businesses.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("revision", sa.Integer(), primary_key=True), sa.Column("rank", sa.Integer(), primary_key=True),
        sa.Column("source_domain", sa.String(255), nullable=False), sa.Column("competitors_count", sa.Integer(), nullable=False),
        sa.Column("competitor_ids", pg.ARRAY(sa.Integer()), nullable=False),
        *[sa.Column(c, sa.Integer(), nullable=False) for c in ("backlinks_count", "follow_count", "nofollow_count", "sponsored_count", "ugc_count", "unknown_count")],
        sa.Column("first_seen", TS), sa.Column("last_seen", TS), sa.Column("first_ingested_at", TS), sa.Column("latest_published_at", TS),
        sa.Column("domain_rating", sa.Float()))
    with op.get_context().autocommit_block():
        op.execute('CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_crd_rank_c ON competitor_referring_domains '
                   '(competitor_domain_id, backlinks_count DESC, source_domain COLLATE "C")')


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_crd_rank_c")
    op.drop_table("business_gap_rows")
    op.drop_table("business_gap_snapshots")
