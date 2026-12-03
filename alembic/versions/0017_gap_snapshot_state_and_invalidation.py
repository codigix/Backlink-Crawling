"""backlink-gap snapshots are rebuilt by the worker, never inside a GET: explicit change revision + lease/backoff state + invalidation triggers

Additive. business_gap_snapshots gains a change counter (`source_revision`, bumped on every relevant data change), the revision the active
snapshot was built from (`built_source_revision`), and the lease / retry columns the worker uses. A snapshot is fresh iff
built_source_revision >= source_revision. The old time-and-counter `signature` is no longer used (column kept, now nullable).

Invalidation is data-driven, not counter-driven: statement-level triggers bump the revision of exactly the businesses that consume the
changed competitor (competitor_referring_domains insert/update/delete, business_competitors insert/delete). Business-side link changes
(new / lost / changed links) call gap_mark_businesses() from application code (backlink_repository.refresh_aggregates and the crawl verdict).

Revision ID: 0017
Revises: 0016
"""
from alembic import op

revision = "0017"
down_revision = "0016"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        ALTER TABLE business_gap_snapshots
          ALTER COLUMN signature DROP NOT NULL, ALTER COLUMN computed_at DROP NOT NULL,
          ALTER COLUMN revision SET DEFAULT 0, ALTER COLUMN total_rows SET DEFAULT 0,
          ADD COLUMN source_revision bigint NOT NULL DEFAULT 0,
          ADD COLUMN built_source_revision bigint NOT NULL DEFAULT 0,
          ADD COLUMN marked_at timestamptz,
          ADD COLUMN rebuild_requested_at timestamptz,
          ADD COLUMN lease_owner text,
          ADD COLUMN lease_expires_at timestamptz,
          ADD COLUMN next_attempt_at timestamptz,
          ADD COLUMN fail_count integer NOT NULL DEFAULT 0,
          ADD COLUMN last_error text,
          ADD COLUMN last_error_at timestamptz,
          ADD COLUMN last_build_seconds double precision""")
    # snapshots written before this migration have no revision history: treat them as stale so the worker rebuilds them once
    op.execute("UPDATE business_gap_snapshots SET source_revision = 1, marked_at = now(), rebuild_requested_at = now() WHERE revision > 0")
    op.create_index("ix_gap_snapshots_due", "business_gap_snapshots", ["rebuild_requested_at"],
                    postgresql_where="built_source_revision < source_revision OR revision = 0")

    from app.models import gap_ddl  # one definition shared with Base.metadata.create_all (tests / scratch databases)
    gap_ddl.install(op.get_bind())


def downgrade() -> None:
    for t, tbl in (("trg_gap_crd_ins", "competitor_referring_domains"), ("trg_gap_crd_upd", "competitor_referring_domains"),
                   ("trg_gap_crd_del", "competitor_referring_domains"), ("trg_gap_bc_ins", "business_competitors"), ("trg_gap_bc_del", "business_competitors")):
        op.execute(f"DROP TRIGGER IF EXISTS {t} ON {tbl}")
    op.execute("DROP FUNCTION IF EXISTS gap_crd_changed()")
    op.execute("DROP FUNCTION IF EXISTS gap_bc_changed()")
    op.execute("DROP FUNCTION IF EXISTS gap_mark_businesses(integer[])")
    op.drop_index("ix_gap_snapshots_due", "business_gap_snapshots")
    # `signature` / `computed_at` go back to NOT NULL only if no unbuilt row exists; rows that were never built are removed (derived data)
    op.execute("DELETE FROM business_gap_snapshots WHERE revision = 0")
    op.execute("UPDATE business_gap_snapshots SET signature = COALESCE(signature, ''), computed_at = COALESCE(computed_at, now())")
    op.execute("""
        ALTER TABLE business_gap_snapshots
          DROP COLUMN source_revision, DROP COLUMN built_source_revision, DROP COLUMN marked_at, DROP COLUMN rebuild_requested_at,
          DROP COLUMN lease_owner, DROP COLUMN lease_expires_at, DROP COLUMN next_attempt_at, DROP COLUMN fail_count,
          DROP COLUMN last_error, DROP COLUMN last_error_at, DROP COLUMN last_build_seconds,
          ALTER COLUMN signature SET NOT NULL, ALTER COLUMN computed_at SET NOT NULL,
          ALTER COLUMN revision DROP DEFAULT, ALTER COLUMN total_rows DROP DEFAULT""")
