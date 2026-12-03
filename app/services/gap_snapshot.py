"""Backlink-gap snapshots: the ranked combined gap of a business (all its competitors) stored in PostgreSQL.

GET never builds one. Data changes bump `business_gap_snapshots.source_revision` (triggers on competitor data and relationships,
`mark()` for business-side link changes); the worker claims due rows under a lease, builds a NEW revision in one transaction, validates
it and flips the pointer in the same transaction. Readers keep reading the previous complete revision until that commit, a failed or
crashed build leaves it untouched (the transaction rolls back), and a crashed worker's lease expires so another worker retries."""
import logging
import time

from sqlalchemy import text

from app.core.config import Settings

log = logging.getLogger(__name__)

# the business already has a referring domain when it is in its referring_domains list (stored links + provider domains such as
# OpenPageScore) OR has a non-lost stored backlink from it
NOT_OWN = """crd.source_domain <> ALL(CAST(:own AS text[]))
          AND NOT EXISTS (SELECT 1 FROM referring_domains rd WHERE rd.business_id = :b AND rd.referring_domain = crd.source_domain)
          AND NOT EXISTS (SELECT 1 FROM backlink_records br WHERE br.business_id = :b AND br.source_domain = crd.source_domain AND br.status <> 'lost')"""
AGG_COLS = ("backlinks_count", "follow_count", "nofollow_count", "sponsored_count", "ugc_count", "unknown_count",
            "first_seen", "last_seen", "first_ingested_at", "latest_published_at", "domain_rating")
ROW_COLS = "source_domain, competitors_count, competitor_ids, " + ", ".join(AGG_COLS)


async def mark(s, business_id: int) -> None:
    """Explicit invalidation for business-side link changes (new / lost / changed links): bumps the revision in the caller's transaction."""
    await s.execute(text("SELECT gap_mark_businesses(ARRAY[CAST(:b AS integer)])"), {"b": business_id})


async def meta(s, business_id: int):
    return (await s.execute(text("""SELECT revision, total_rows, source_revision, built_source_revision, computed_at, rebuild_requested_at,
        last_error, fail_count, extract(epoch FROM now() - computed_at) AS age FROM business_gap_snapshots WHERE business_id = :b"""),
                            {"b": business_id})).first()


async def request(s, business_id: int) -> None:
    """A GET found no snapshot row at all: queue the first build (idempotent; the caller commits). Never builds anything."""
    await s.execute(text("""INSERT INTO business_gap_snapshots (business_id, source_revision, marked_at, rebuild_requested_at)
        VALUES (:b, 1, now(), now()) ON CONFLICT (business_id) DO NOTHING"""), {"b": business_id})


async def read_page(s, business_id: int, revision: int, limit: int, offset: int):
    """A primary-key range on (business, revision, rank): no sort, no OFFSET scan."""
    return (await s.execute(text(f"""SELECT {ROW_COLS} FROM business_gap_rows
        WHERE business_id = :b AND revision = :rev AND rank > :off AND rank <= :end ORDER BY rank"""),
                            {"b": business_id, "rev": revision, "off": offset, "end": offset + limit})).mappings().all()


async def claim_due(sf, settings: Settings, worker_id: str) -> dict | None:
    """Atomically lease one snapshot that needs a build. A first build starts at once; a rebuild waits for a quiet period
    (`gap_debounce_seconds` since the last change, at most `gap_max_wait_seconds` since the first) so an ingestion that changes data
    on every page costs one rebuild, not one per page."""
    async with sf() as s, s.begin():
        r = (await s.execute(text("""
            UPDATE business_gap_snapshots SET lease_owner = :w, lease_expires_at = now() + :lease * interval '1 second'
            WHERE business_id = (
                SELECT business_id FROM business_gap_snapshots
                WHERE (revision = 0 OR built_source_revision < source_revision OR (:age > 0 AND computed_at < now() - :age * interval '1 second'))
                  AND (lease_expires_at IS NULL OR lease_expires_at < now())
                  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
                  AND (revision = 0 OR built_source_revision >= source_revision
                       OR marked_at <= now() - :deb * interval '1 second' OR rebuild_requested_at <= now() - :wait * interval '1 second')
                ORDER BY rebuild_requested_at NULLS LAST, business_id LIMIT 1 FOR UPDATE SKIP LOCKED)
            RETURNING business_id, source_revision, revision"""),
                                {"w": worker_id, "lease": settings.gap_lease_seconds, "age": settings.gap_cache_seconds,
                                 "deb": settings.gap_debounce_seconds, "wait": settings.gap_max_wait_seconds})).mappings().first()
    return dict(r) if r else None


async def build(sf, job: dict) -> int:
    """Build revision+1 and activate it atomically. Returns the number of ranked domains. Any exception rolls everything back."""
    t0 = time.perf_counter()
    b = job["business_id"]
    async with sf() as s, s.begin():
        own = {r[0] for r in (await s.execute(text("""SELECT normalized_domain FROM businesses WHERE id = :b
            UNION SELECT domain FROM business_target_domains WHERE business_id = :b"""), {"b": b}))}
        rev = (await s.execute(text("SELECT revision FROM business_gap_snapshots WHERE business_id = :b"), {"b": b})).scalar_one() + 1
        await s.execute(text("SET LOCAL work_mem = '64MB'"))  # one-off aggregate over every competitor's summary rows
        total = (await s.execute(text(f"""
            WITH ins AS (
              INSERT INTO business_gap_rows (business_id, revision, rank, {ROW_COLS})
              SELECT :b, :rev, row_number() OVER (ORDER BY competitors_count DESC, backlinks_count DESC, source_domain), {ROW_COLS}
              FROM (SELECT (crd.source_domain COLLATE "C") AS source_domain, count(*)::int AS competitors_count,
                           array_agg(crd.competitor_domain_id ORDER BY crd.competitor_domain_id) AS competitor_ids,
                           sum(crd.backlinks_count)::int AS backlinks_count, sum(crd.follow_count)::int AS follow_count,
                           sum(crd.nofollow_count)::int AS nofollow_count, sum(crd.sponsored_count)::int AS sponsored_count,
                           sum(crd.ugc_count)::int AS ugc_count, sum(crd.unknown_count)::int AS unknown_count,
                           min(crd.first_seen) AS first_seen, max(crd.last_seen) AS last_seen, min(crd.first_ingested_at) AS first_ingested_at,
                           max(crd.latest_published_at) AS latest_published_at, max(crd.domain_rating) AS domain_rating
                    FROM competitor_referring_domains crd
                    JOIN business_competitors bc ON bc.competitor_domain_id = crd.competitor_domain_id AND bc.business_id = :b
                    WHERE {NOT_OWN}
                    GROUP BY crd.source_domain COLLATE "C") a
              RETURNING 1)
            SELECT count(*) FROM ins"""), {"b": b, "rev": rev, "own": sorted(own)})).scalar_one()
        # validate before activation: the stored revision is complete and its ranks are exactly 1..total
        n, top = (await s.execute(text("SELECT count(*), COALESCE(max(rank), 0) FROM business_gap_rows WHERE business_id = :b AND revision = :rev"),
                                  {"b": b, "rev": rev})).one()
        if not (n == total == top):
            raise RuntimeError(f"gap snapshot validation failed: inserted={total} stored={n} max_rank={top}")
        secs = time.perf_counter() - t0
        await s.execute(text("""UPDATE business_gap_snapshots SET revision = :rev, total_rows = :t, built_source_revision = :src, computed_at = now(),
              lease_owner = NULL, lease_expires_at = NULL, fail_count = 0, next_attempt_at = NULL, last_error = NULL, last_build_seconds = :sec,
              rebuild_requested_at = CASE WHEN source_revision > :src THEN rebuild_requested_at ELSE NULL END
            WHERE business_id = :b"""), {"rev": rev, "t": total, "src": job["source_revision"], "sec": secs, "b": b})
        await s.execute(text("DELETE FROM business_gap_rows WHERE business_id = :b AND revision <> :rev"), {"b": b, "rev": rev})
    return total


async def _fail(sf, job: dict, err: Exception) -> None:
    async with sf() as s, s.begin():  # the previous complete snapshot (if any) stays active; retry with exponential backoff
        await s.execute(text("""UPDATE business_gap_snapshots SET lease_owner = NULL, lease_expires_at = NULL, fail_count = fail_count + 1,
            last_error = :e, last_error_at = now(), next_attempt_at = now() + least(3600, 30 * power(2, least(fail_count, 7))) * interval '1 second'
            WHERE business_id = :b"""), {"e": repr(err)[:500], "b": job["business_id"]})


async def run_due(sf, settings: Settings, worker_id: str) -> int:
    """Worker step: build at most one due snapshot. Returns 1 when one was claimed (the worker loop then immediately goes again)."""
    job = await claim_due(sf, settings, worker_id)
    if job is None:
        return 0
    try:
        total = await build(sf, job)
        log.info("gap snapshot built business=%s domains=%s", job["business_id"], total)
    except Exception as e:  # noqa: BLE001 - keep the worker alive; the old snapshot stays active
        log.exception("gap snapshot build failed for business %s", job["business_id"])
        try:
            await _fail(sf, job, e)
        except Exception:  # noqa: BLE001 - if even this fails the lease simply expires
            log.exception("could not record the gap snapshot failure")
    return 1
