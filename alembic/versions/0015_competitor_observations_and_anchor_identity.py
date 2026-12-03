"""competitor backlinks: anchor-aware link identity, per-date observations (history), sync quality + per-row outcome accounting

Why (evidence from the raw APIBacklinks pages for one competitor, 5,250 rows): a provider row is ONE OBSERVATION of a link on ONE seen_date,
so the same link appears many times; and the same source page links to one destination with several different anchors on the same date,
which are distinct links. The old identity (source, destination, type) merged those coexisting links and the link row kept only the
latest raw row, so neither the second anchor nor the observation history survived.

Additive for data: nothing is deleted. The unique constraint on competitor_backlinks is widened by `anchor_key`, so every existing row stays valid.

Revision ID: 0015
Revises: 0014
"""
import hashlib

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

revision = "0015"
down_revision = "0014"
branch_labels = None
depends_on = None

TS = sa.DateTime(timezone=True)


def _anchor_key(text: str | None) -> str:
    """Same rule as app.utils.fingerprint.anchor_key (kept inline: a migration must not depend on application code)."""
    n = " ".join((text or "").split()).lower()
    return hashlib.sha256(n.encode()).hexdigest()[:16] if n else ""


def upgrade() -> None:
    bind = op.get_bind()
    op.add_column("competitor_backlinks", sa.Column("anchor_key", sa.String(16), nullable=False, server_default=""))
    # backfill the key of every stored row from its stored anchor (batched, in Python so it is byte-for-byte the application's rule)
    last = 0
    while True:
        rows = bind.execute(sa.text("SELECT id, anchor_text FROM competitor_backlinks WHERE id > :i ORDER BY id LIMIT 5000"), {"i": last}).all()
        if not rows:
            break
        bind.execute(sa.text("UPDATE competitor_backlinks SET anchor_key = :k WHERE id = :i"), [{"k": _anchor_key(r.anchor_text), "i": r.id} for r in rows if _anchor_key(r.anchor_text)])
        last = rows[-1].id
    op.drop_constraint("competitor_backlinks_competitor_domain_id_fingerprint_key", "competitor_backlinks", type_="unique")
    op.create_unique_constraint("uq_cbl_identity", "competitor_backlinks",
                                ["competitor_domain_id", "fingerprint", "anchor_key"])

    op.create_table(
        "competitor_backlink_observations",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("backlink_id", sa.Integer(), sa.ForeignKey("competitor_backlinks.id", ondelete="CASCADE"), nullable=False),
        sa.Column("competitor_domain_id", sa.Integer(), sa.ForeignKey("competitor_domains.id", ondelete="CASCADE"), nullable=False),
        sa.Column("observed_on", sa.Date(), nullable=False),
        sa.Column("is_nofollow", sa.Boolean()), sa.Column("rel", sa.Text()), sa.Column("anchor_text", sa.Text()),
        sa.Column("domain_rating", sa.Float()), sa.Column("first_sync_id", sa.Integer()),
        sa.Column("raw", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("created_at", TS, server_default=sa.func.now()),
        sa.UniqueConstraint("backlink_id", "observed_on"))
    op.create_index("ix_cbo_competitor", "competitor_backlink_observations", ["competitor_domain_id"])

    # each stored link already holds exactly one real observation (its latest raw row): keep it as an observation, nothing invented
    op.execute("""INSERT INTO competitor_backlink_observations (backlink_id, competitor_domain_id, observed_on, is_nofollow, rel, anchor_text, domain_rating, raw)
        SELECT id, competitor_domain_id, (last_seen AT TIME ZONE 'UTC')::date, is_nofollow, rel_attributes, anchor_text, domain_rating, raw
        FROM competitor_backlinks WHERE last_seen IS NOT NULL ON CONFLICT DO NOTHING""")
    # first_seen was never filled; the earliest observation we hold for a stored link is that one observation
    op.execute("UPDATE competitor_backlinks SET first_seen = last_seen WHERE first_seen IS NULL AND last_seen IS NOT NULL")

    op.add_column("competitor_domains", sa.Column("observation_count", sa.Integer(), nullable=False, server_default="0"))
    op.add_column("competitor_domains", sa.Column("sync_quality", sa.String(24)))
    op.add_column("competitor_domains", sa.Column("sync_warnings", pg.JSONB(), nullable=False, server_default=sa.text("'[]'::jsonb")))
    op.add_column("competitor_sync_history", sa.Column("outcomes", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")))
    op.execute("""UPDATE competitor_domains cd SET observation_count = o.n
        FROM (SELECT competitor_domain_id, count(*) n FROM competitor_backlink_observations GROUP BY 1) o WHERE o.competitor_domain_id = cd.id""")
    # a completed sync before this migration has no per-row accounting: say so instead of claiming 'complete'
    op.execute("UPDATE competitor_domains SET sync_quality = 'unverified', sync_warnings = '[\"synced before per-row accounting existed\"]'::jsonb "
               "WHERE initial_sync_completed_at IS NOT NULL")


def downgrade() -> None:
    op.drop_column("competitor_sync_history", "outcomes")
    for c in ("sync_warnings", "sync_quality", "observation_count"):
        op.drop_column("competitor_domains", c)
    op.drop_table("competitor_backlink_observations")
    op.drop_constraint("uq_cbl_identity", "competitor_backlinks", type_="unique")
    # only possible while no two instances share a fingerprint; refuse instead of deleting data
    op.create_unique_constraint("competitor_backlinks_competitor_domain_id_fingerprint_key", "competitor_backlinks", ["competitor_domain_id", "fingerprint"])
    op.drop_column("competitor_backlinks", "anchor_key")
