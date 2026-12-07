"""manual_backlink_candidates: user-submitted source URLs that have no resolvable business or target URL yet.

Additive only: one new table, no change to backlink_records or any existing data.

Revision ID: 0022
Revises: 0021
"""
from alembic import op

revision = "0022"
down_revision = "0021"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""CREATE TABLE manual_backlink_candidates (
        id serial PRIMARY KEY,
        candidate_key varchar(64) NOT NULL UNIQUE,
        business_id integer REFERENCES businesses (id) ON DELETE CASCADE,
        source_url text NOT NULL,
        normalized_source_url text NOT NULL,
        source_domain varchar(255) NOT NULL,
        target_url text,
        normalized_target_url text,
        requested_domain varchar(255),
        anchor_text text,
        link_type varchar(16),
        placement varchar(16),
        published_at timestamptz,
        reason varchar(32) NOT NULL,
        provider varchar(32) NOT NULL DEFAULT 'manual',
        created_at timestamptz NOT NULL DEFAULT now())""")
    op.execute("CREATE INDEX ix_manual_candidate_business ON manual_backlink_candidates (business_id) WHERE business_id IS NOT NULL")


def downgrade() -> None:
    op.execute("DROP TABLE manual_backlink_candidates")
