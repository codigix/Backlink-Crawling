"""maintained per-(competitor, referring domain) summary; backfilled from stored competitor backlinks

Revision ID: 0014
Revises: 0013
"""
from alembic import op
import sqlalchemy as sa

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "competitor_referring_domains",
        sa.Column("competitor_domain_id", sa.Integer(), sa.ForeignKey("competitor_domains.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("source_domain", sa.String(255), primary_key=True),
        *[sa.Column(c, sa.Integer(), nullable=False) for c in (
            "backlinks_count", "follow_count", "nofollow_count", "sponsored_count", "ugc_count", "unknown_count",
            "linked_pages_count", "source_pages_count", "link_types_count")],
        sa.Column("first_seen", TS), sa.Column("last_seen", TS), sa.Column("first_ingested_at", TS, nullable=False),
        sa.Column("latest_published_at", TS), sa.Column("domain_rating", sa.Float()))
    op.create_index("ix_crd_rank", "competitor_referring_domains", ["competitor_domain_id", sa.text("backlinks_count DESC"), "source_domain"])
    # backfill (additive: reads competitor_backlinks, writes only the new table)
    op.execute("""
        INSERT INTO competitor_referring_domains
        SELECT competitor_domain_id, source_domain, count(*), count(*) FILTER (WHERE link_class = 'follow'), count(*) FILTER (WHERE is_nofollow),
               count(*) FILTER (WHERE is_sponsored), count(*) FILTER (WHERE is_ugc), count(*) FILTER (WHERE link_class = 'unknown'),
               count(DISTINCT destination_url), count(DISTINCT source_url), count(DISTINCT link_type), min(first_seen), max(last_seen),
               min(first_ingested_at), max(published_at), max(domain_rating)
        FROM competitor_backlinks GROUP BY competitor_domain_id, source_domain""")


def downgrade() -> None:
    op.drop_table("competitor_referring_domains")
