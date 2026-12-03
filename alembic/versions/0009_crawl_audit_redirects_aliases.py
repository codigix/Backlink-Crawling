"""crawl audit columns, redirect chains, rejected search results, verified target domains

Revision ID: 0009
Revises: 0008
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None

_ATTEMPT_COLS = [("page_state", sa.String(28)), ("failure_category", sa.String(24)), ("renderer", sa.String(12)),
                 ("final_url", sa.Text()), ("content_type", sa.String(100)), ("content_length", sa.Integer()),
                 ("fetch_ms", sa.Integer()), ("anchors_extracted", sa.Integer()), ("target_links_matched", sa.Integer()),
                 ("source_platform", sa.String(32)), ("redirect_chain", pg.JSONB())]


def upgrade() -> None:
    for name, typ in _ATTEMPT_COLS:
        op.add_column("crawl_attempts", sa.Column(name, typ, nullable=True))
    op.add_column("discovery_batches", sa.Column("rejected", pg.JSONB(), nullable=True))  # [{"url":..., "reason":...}]
    op.add_column("backlink_records", sa.Column("redirect_chain", pg.JSONB(), nullable=True))  # hops when found via a redirect
    op.create_table(
        "business_target_domains",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("business_id", sa.Integer(), sa.ForeignKey("businesses.id", ondelete="CASCADE"), nullable=False),
        sa.Column("domain", sa.String(255), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.UniqueConstraint("business_id", "domain"))


def downgrade() -> None:
    op.drop_table("business_target_domains")
    op.drop_column("backlink_records", "redirect_chain")
    op.drop_column("discovery_batches", "rejected")
    for name, _ in _ATTEMPT_COLS:
        op.drop_column("crawl_attempts", name)
