"""business_search_queries.relevant_count: how many of a query's results the relevance filter judged relevant.
Feeds the per-query-type yield statistics.

Additive: one column with a constant default (no table rewrite, existing rows untouched).

Revision ID: 0020
Revises: 0019
"""
from alembic import op

revision = "0020"
down_revision = "0019"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE business_search_queries ADD COLUMN relevant_count integer NOT NULL DEFAULT 0")


def downgrade() -> None:
    op.execute("ALTER TABLE business_search_queries DROP COLUMN relevant_count")
