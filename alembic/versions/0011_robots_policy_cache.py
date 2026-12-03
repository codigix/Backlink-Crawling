"""shared robots.txt policy cache keyed by origin

Revision ID: 0011
Revises: 0010
"""
from alembic import op
import sqlalchemy as sa

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "robots_policy_cache",
        sa.Column("origin", sa.String(300), primary_key=True),
        sa.Column("user_agent", sa.String(200), nullable=False),
        sa.Column("robots_content", sa.Text()),
        sa.Column("fetch_status", sa.String(24), nullable=False),  # ok | unavailable | restricted | unreachable | rate_limited | invalid
        sa.Column("http_status", sa.Integer()),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("crawl_delay_s", sa.Float()),
        sa.Column("fetch_error", sa.Text()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False))


def downgrade() -> None:
    op.drop_table("robots_policy_cache")
