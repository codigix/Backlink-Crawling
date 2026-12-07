"""pending_seed_verifications: redirect-dependent seeds (share.google ...) whose destination could not be verified yet are kept here,
not in crawl_queue, and re-checked with bounded backoff.

Additive only: one new table.

Revision ID: 0024
Revises: 0023
"""
from alembic import op

revision = "0024"
down_revision = "0023"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""CREATE TABLE pending_seed_verifications (
        id serial PRIMARY KEY,
        business_id integer NOT NULL REFERENCES businesses (id) ON DELETE CASCADE,
        url text NOT NULL,
        url_key varchar(64) NOT NULL,
        domain_only boolean NOT NULL DEFAULT false,
        reason varchar(64) NOT NULL,
        attempts integer NOT NULL DEFAULT 0,
        status varchar(12) NOT NULL DEFAULT 'pending',
        next_attempt_at timestamptz NOT NULL DEFAULT now(),
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT uq_pending_seed UNIQUE (business_id, url_key))""")
    op.execute("CREATE INDEX ix_pending_seed_due ON pending_seed_verifications (next_attempt_at) WHERE status = 'pending'")


def downgrade() -> None:
    op.execute("DROP TABLE pending_seed_verifications")
