"""shared competitor registry, business relationships, competitor backlinks, sync history (additive only)

Revision ID: 0013
Revises: 0012
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "competitor_domains",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("normalized_domain", sa.String(255), nullable=False, unique=True),
        sa.Column("provider", sa.String(32), nullable=False, server_default="apibacklinks"),
        sa.Column("sync_status", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("initial_sync_completed_at", TS), sa.Column("last_sync_started_at", TS),
        sa.Column("last_successful_sync_at", TS), sa.Column("next_refresh_at", TS),
        sa.Column("next_attempt_at", TS, server_default=sa.text("now()")),
        sa.Column("lease_owner", sa.String(100)), sa.Column("lease_expires_at", TS),
        sa.Column("checkpoint_page", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("checkpoint_sync_id", sa.Integer()),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text()),
        sa.Column("provider_total", sa.Integer()),
        sa.Column("provider_truncated", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        *[sa.Column(c, sa.Integer(), nullable=False, server_default="0") for c in (
            "backlink_count", "referring_domain_count", "follow_count", "nofollow_count", "sponsored_count", "ugc_count", "unknown_count")],
        sa.Column("created_at", TS, server_default=sa.func.now()), sa.Column("updated_at", TS, server_default=sa.func.now()))
    op.create_index("ix_competitor_due", "competitor_domains", ["next_attempt_at"], postgresql_where=sa.text("next_attempt_at IS NOT NULL"))

    op.create_table(
        "business_competitors",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("business_id", sa.Integer(), sa.ForeignKey("businesses.id", ondelete="CASCADE"), nullable=False),
        sa.Column("competitor_domain_id", sa.Integer(), sa.ForeignKey("competitor_domains.id", ondelete="CASCADE"), nullable=False),
        sa.Column("created_at", TS, server_default=sa.func.now()), sa.Column("updated_at", TS, server_default=sa.func.now()),
        sa.UniqueConstraint("business_id", "competitor_domain_id"))
    op.create_index("ix_business_competitors_domain", "business_competitors", ["competitor_domain_id"])

    op.create_table(
        "competitor_backlinks",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("competitor_domain_id", sa.Integer(), sa.ForeignKey("competitor_domains.id", ondelete="CASCADE"), nullable=False),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("provider_backlink_id", sa.String(100)),
        sa.Column("source_url", sa.Text(), nullable=False), sa.Column("destination_url", sa.Text(), nullable=False),
        sa.Column("source_domain", sa.String(255), nullable=False), sa.Column("destination_domain", sa.String(255), nullable=False),
        sa.Column("anchor_text", sa.Text()), sa.Column("rel_attributes", sa.Text()),
        sa.Column("link_type", sa.String(32), nullable=False, server_default="href"),
        sa.Column("is_nofollow", sa.Boolean()),
        sa.Column("is_sponsored", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("is_ugc", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("link_class", sa.String(10), nullable=False),
        sa.Column("placement", sa.String(16)), sa.Column("context", sa.Text()),
        sa.Column("domain_rating", sa.Float()),
        sa.Column("metrics", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("raw", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("published_at", TS), sa.Column("first_seen", TS), sa.Column("last_seen", TS),
        sa.Column("first_ingested_at", TS, nullable=False), sa.Column("last_observed_at", TS, nullable=False),
        sa.UniqueConstraint("competitor_domain_id", "fingerprint"))
    op.create_index("ix_cbl_recent", "competitor_backlinks", ["competitor_domain_id", sa.text("last_seen DESC NULLS LAST"), sa.text("id DESC")])
    op.create_index("ix_cbl_ingested", "competitor_backlinks", ["competitor_domain_id", sa.text("first_ingested_at DESC"), sa.text("id DESC")])
    op.create_index("ix_cbl_srcdomain", "competitor_backlinks", ["competitor_domain_id", "source_domain"])

    op.create_table(
        "competitor_sync_history",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("competitor_domain_id", sa.Integer(), sa.ForeignKey("competitor_domains.id", ondelete="CASCADE"), nullable=False),
        sa.Column("provider", sa.String(32), nullable=False), sa.Column("sync_type", sa.String(16), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("started_at", TS, nullable=False), sa.Column("completed_at", TS),
        *[sa.Column(c, sa.Integer(), nullable=False, server_default="0") for c in (
            "pages_fetched", "records_received", "records_inserted", "records_updated", "records_skipped")],
        sa.Column("error_message", sa.Text()),
        sa.Column("metadata", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")))
    op.create_index("ix_competitor_sync_domain", "competitor_sync_history", ["competitor_domain_id", "started_at"])
    op.create_index("uq_competitor_sync_running", "competitor_sync_history", ["competitor_domain_id"], unique=True,
                    postgresql_where=sa.text("status = 'running'"))

    # gap anti-join: "does the business already have a link from this source domain?"
    op.create_index("ix_backlink_business_srcdomain", "backlink_records", ["business_id", "source_domain"])


def downgrade() -> None:
    op.drop_index("ix_backlink_business_srcdomain", "backlink_records")
    for t in ("competitor_sync_history", "competitor_backlinks", "business_competitors", "competitor_domains"):
        op.drop_table(t)
