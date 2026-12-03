"""persistent per-domain politeness state (robots crawl-delay, request slots, 429 backoff)

Revision ID: 0010
Revises: 0009
"""
from alembic import op
import sqlalchemy as sa

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "domain_throttle",
        sa.Column("domain", sa.String(255), primary_key=True),
        sa.Column("next_allowed_at", sa.DateTime(timezone=True)),
        sa.Column("crawl_delay_s", sa.Float()),
        sa.Column("robots_checked_at", sa.DateTime(timezone=True)),
        sa.Column("blocked_until", sa.DateTime(timezone=True)),
        sa.Column("rate_limit_hits", sa.Integer(), server_default="0", nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_table("domain_throttle")
