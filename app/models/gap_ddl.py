"""PostgreSQL objects that keep business_gap_snapshots invalidated (functions + statement-level triggers).
ONE definition, used by migration 0017 and installed by Base.metadata.create_all (tests, scratch databases), so they cannot drift."""
from sqlalchemy import event, text

from app.models.base import Base

FUNCTIONS = [
    """CREATE OR REPLACE FUNCTION gap_mark_businesses(ids integer[]) RETURNS void LANGUAGE sql AS $$
        INSERT INTO business_gap_snapshots (business_id, source_revision, marked_at, rebuild_requested_at)
        SELECT b.id, 1, now(), now() FROM businesses b WHERE b.id = ANY(ids) ORDER BY b.id  -- one lock order: no deadlock between writers
        ON CONFLICT (business_id) DO UPDATE SET source_revision = business_gap_snapshots.source_revision + 1, marked_at = now(),
            rebuild_requested_at = COALESCE(business_gap_snapshots.rebuild_requested_at, now())
    $$""",
    # every trigger below names its transition table `changed`
    """CREATE OR REPLACE FUNCTION gap_crd_changed() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        PERFORM gap_mark_businesses(ARRAY(SELECT DISTINCT bc.business_id FROM business_competitors bc
                                          WHERE bc.competitor_domain_id IN (SELECT DISTINCT competitor_domain_id FROM changed)));
        RETURN NULL;
    END $$""",
    """CREATE OR REPLACE FUNCTION gap_bc_changed() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        PERFORM gap_mark_businesses(ARRAY(SELECT DISTINCT business_id FROM changed));
        RETURN NULL;
    END $$""",
]
TRIGGERS = [
    ("trg_gap_crd_ins", "competitor_referring_domains", "INSERT", "NEW", "gap_crd_changed"),
    ("trg_gap_crd_upd", "competitor_referring_domains", "UPDATE", "NEW", "gap_crd_changed"),
    ("trg_gap_crd_del", "competitor_referring_domains", "DELETE", "OLD", "gap_crd_changed"),
    ("trg_gap_bc_ins", "business_competitors", "INSERT", "NEW", "gap_bc_changed"),
    ("trg_gap_bc_del", "business_competitors", "DELETE", "OLD", "gap_bc_changed"),
]


def trigger_sql(name: str, table: str, op: str, which: str, fn: str) -> str:
    return f"CREATE TRIGGER {name} AFTER {op} ON {table} REFERENCING {which} TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION {fn}()"


def install(connection) -> None:
    for f in FUNCTIONS:
        connection.execute(text(f))
    for t in TRIGGERS:
        connection.execute(text(f"DROP TRIGGER IF EXISTS {t[0]} ON {t[1]}"))
        connection.execute(text(trigger_sql(*t)))


@event.listens_for(Base.metadata, "after_create")
def _install_after_create(target, connection, **kw):  # create_all: tests and scratch databases
    install(connection)
