from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import false, func, literal_column, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

import logging

from app.core.config import Settings
from app.core.logging import log
from app.models import CrawlQueue, DiscoveredPage, DiscoveredPageSource

from app.services.scheduler import gate_sql, lock_active_turns
from app.utils.url_filter import is_excluded_url

logger = logging.getLogger(__name__)
ELIGIBLE = ("pending", "retry_wait")
CHUNK = 400


@dataclass
class QueueItem:
    url: str
    canonical_url: str
    domain: str
    provider: str  # keenable | crawlee | verification
    priority: int
    depth: int
    source_ref: str  # "q:<id>" | "page:<id>" | "verify"
    query_id: int | None = None
    title: str | None = None
    snippet: str | None = None
    published_at: datetime | None = None
    fingerprint: str = ""
    batch_id: int | None = None  # discovery batch this URL (and everything crawled from it) belongs to


async def enqueue(s: AsyncSession, business_id: int, items: list[QueueItem], now: datetime, settings: Settings) -> tuple[int, int]:
    """Register discovered pages and queue them. One page row and one queue row per canonical URL, whatever
    discovered it; every (provider, query) attribution is kept. Budgets are soft caps (a concurrent enqueue
    can overshoot by a few rows). Returns (new_pages, new_queue_rows)."""
    if not items:
        return 0, 0
    allowed = [it for it in items if not is_excluded_url(it.url, settings.excluded_paths)]  # path rules: before any row or budget is touched
    if len(allowed) < len(items):
        log(logger, "URL_SKIPPED_PATH_RULE", business_id=business_id, skipped=len(items) - len(allowed), admitted=len(allowed))
    if not allowed:
        return 0, 0
    items = allowed
    # collapse duplicates inside this call, keeping every attribution
    by_url: dict[str, QueueItem] = {}
    refs: dict[str, list[QueueItem]] = {}
    for it in items:
        refs.setdefault(it.canonical_url, []).append(it)
        cur = by_url.get(it.canonical_url)
        if cur is None or it.priority > cur.priority:
            by_url[it.canonical_url] = it
    # Verification jobs (pages of already-stored backlinks) are capped by CRAWLEE_VERIFY_SEED_LIMIT and must not use up
    # the discovery budget.
    # The page budget is PER BATCH (search + everything crawled from it); lifetime totals are never capped. Rows without a batch
    # (legacy / manual) share one bucket.
    used: dict[int | None, int] = {}
    for bid_, n in (await s.execute(text(
            "SELECT batch_id, count(*) FROM crawl_queue WHERE business_id = :b AND provider <> 'verification' "
            "AND (batch_id = ANY(:ids) OR (batch_id IS NULL AND :nul)) GROUP BY 1"),
            {"b": business_id, "ids": [i.batch_id for i in by_url.values() if i.batch_id is not None],
             "nul": any(i.batch_id is None for i in by_url.values())})).all():
        used[bid_] = n
    over: set[int] = set()
    budget = settings.page_budget
    per_domain = dict((await s.execute(text(
        "SELECT referring_domain, count(*) FROM crawl_queue WHERE business_id = :b AND referring_domain = ANY(:d) GROUP BY 1"),
        {"b": business_id, "d": list({i.domain for i in by_url.values()})})).all())
    existing = {r[0] for r in (await s.execute(select(CrawlQueue.canonical_url).where(
        CrawlQueue.business_id == business_id, CrawlQueue.canonical_url.in_(list(by_url))))).all()}
    keep: list[QueueItem] = []
    for it in sorted(by_url.values(), key=lambda i: -i.priority):
        if it.canonical_url in existing:
            keep.append(it)  # already queued: still record attribution / bump priority, costs no budget
            continue
        if it.provider == "verification":
            keep.append(it)
            continue
        if it.provider == "seed":  # user-submitted seeds (and pages expanded from them) are outside the discovery batch budget; the per-domain cap still applies
            if per_domain.get(it.domain, 0) >= settings.crawlee_max_pages_per_domain:
                continue
            per_domain[it.domain] = per_domain.get(it.domain, 0) + 1
            keep.append(it)
            continue
        if used.get(it.batch_id, 0) >= budget:
            if it.batch_id is not None:
                over.add(it.batch_id)
            continue
        if per_domain.get(it.domain, 0) >= settings.crawlee_max_pages_per_domain:
            continue
        used[it.batch_id] = used.get(it.batch_id, 0) + 1
        per_domain[it.domain] = per_domain.get(it.domain, 0) + 1
        keep.append(it)

    if over:  # normal boundary, not an error: the batch drains, completes, and the next search starts
        await s.execute(text("UPDATE discovery_batches SET budget_reached_at = coalesce(budget_reached_at, :n) WHERE id = ANY(:ids)"),
                        {"n": now, "ids": list(over)})
    new_pages = new_rows = 0
    for i in range(0, len(keep), CHUNK):
        chunk = keep[i:i + CHUNK]
        ins = pg_insert(DiscoveredPage).values([{
            "business_id": business_id, "url": it.url[:2000], "canonical_url": it.canonical_url, "url_fingerprint": it.fingerprint,
            "referring_domain": it.domain, "title": it.title, "snippet": it.snippet, "published_at": it.published_at,
            "first_provider": it.provider, "first_discovered_at": now, "last_discovered_at": now} for it in chunk])
        res = (await s.execute(ins.on_conflict_do_update(
            index_elements=["business_id", "canonical_url"],
            set_={"last_discovered_at": now, "title": func.coalesce(DiscoveredPage.title, ins.excluded.title),
                  "snippet": func.coalesce(DiscoveredPage.snippet, ins.excluded.snippet),
                  "published_at": func.coalesce(DiscoveredPage.published_at, ins.excluded.published_at)})
            .returning(DiscoveredPage.id, DiscoveredPage.canonical_url, literal_column("(xmax = 0)").label("new")))).all()
        page_ids = {r.canonical_url: r.id for r in res}
        new_pages += sum(1 for r in res if r.new)
        src_rows = {}
        for it in chunk:
            for ref in refs[it.canonical_url]:
                src_rows[(page_ids[it.canonical_url], ref.provider, ref.source_ref)] = {
                    "page_id": page_ids[it.canonical_url], "provider": ref.provider, "source_ref": ref.source_ref,
                    "query_id": ref.query_id, "batch_id": ref.batch_id, "discovered_at": now}
        await s.execute(pg_insert(DiscoveredPageSource).values(list(src_rows.values()))
                        .on_conflict_do_nothing(index_elements=["page_id", "provider", "source_ref"]))
        q = pg_insert(CrawlQueue).values([{
            "business_id": business_id, "page_id": page_ids[it.canonical_url], "url": it.url[:2000],
            "canonical_url": it.canonical_url, "referring_domain": it.domain, "provider": it.provider, "priority": it.priority,
            "depth": it.depth, "status": "pending", "next_crawl_at": now, "first_discovered_at": now,
            "batch_id": it.batch_id} for it in chunk])
        qres = (await s.execute(q.on_conflict_do_update(  # existing row: never reset its state, only improve priority/depth
            index_elements=["business_id", "canonical_url"],
            set_={"priority": func.greatest(CrawlQueue.priority, q.excluded.priority),
                  "depth": func.least(CrawlQueue.depth, q.excluded.depth)})
            .returning(literal_column("(xmax = 0)").label("new")))).all()
        new_rows += sum(1 for r in qres if r.new)
    return new_pages, new_rows


async def recover_and_schedule(s: AsyncSession, now: datetime, settings: Settings) -> tuple[int, int]:
    """(1) expired leases (a worker died) become retryable again, counting toward the retry limit so a poison
    page cannot loop forever; (2) completed pages that are due are re-queued by rescheduling their one row."""
    rec = await s.execute(text("""
        UPDATE crawl_queue SET lease_owner = NULL, lease_expires_at = NULL, retry_count = retry_count + 1,
               status = CASE WHEN retry_count + 1 > :maxr THEN 'failed' ELSE 'retry_wait' END,
               last_error = 'lease expired (worker stopped)', next_crawl_at = :now
        WHERE status IN ('leased','running') AND lease_expires_at < :now
    """), {"now": now, "maxr": settings.crawlee_max_retries})
    due = await s.execute(text("""
        UPDATE crawl_queue SET status = 'pending', retry_count = 0, lease_owner = NULL, lease_expires_at = NULL
        WHERE status = 'completed' AND next_crawl_at <= :now
    """), {"now": now})
    # Bounded re-verification of failed / blocked pages that still hold stored backlinks (a deleted or restricted source page must not keep
    # its links 'active' forever). Goes back through the normal lease(): scheduler gate, per-domain caps, robots and throttle all still apply.
    rev = await s.execute(text("""
        UPDATE crawl_queue q SET status = 'pending', retry_count = 0, lease_owner = NULL, lease_expires_at = NULL,
               reverify_count = reverify_count + 1, next_crawl_at = :now
        WHERE q.status IN ('failed','blocked') AND q.reverify_count < :maxv
          AND coalesce(q.last_crawled_at, q.first_discovered_at) <= CAST(:now AS timestamptz) - make_interval(secs => CAST(:days AS double precision) * 86400 * power(2, q.reverify_count))
          AND EXISTS (SELECT 1 FROM backlink_records b WHERE b.business_id = q.business_id AND b.normalized_source_url = q.canonical_url)
    """), {"now": now, "maxv": settings.crawlee_reverify_max, "days": settings.crawlee_reverify_days})
    # Long-term re-check of pages that hold 'lost' backlinks: a page its owner restored (or a link marked lost under the old single-miss rule,
    # miss_count = 0 = never confirmed) is crawled again. Only crawl evidence reactivates a link (upsert); first after crawlee_lost_recheck_days,
    # doubling, at most crawlee_lost_recheck_max times. Legacy rows get their first check immediately. Normal lease() rules still apply.
    lost = await s.execute(text("""
        UPDATE crawl_queue q SET status = 'pending', retry_count = 0, lease_owner = NULL, lease_expires_at = NULL,
               lost_recheck_count = lost_recheck_count + 1, next_crawl_at = :now
        WHERE q.status IN ('completed','skipped','failed','blocked') AND q.lost_recheck_count < :maxl
          AND EXISTS (SELECT 1 FROM backlink_records b WHERE b.business_id = q.business_id AND b.normalized_source_url = q.canonical_url
                      AND b.status = 'lost' AND (b.miss_count = 0 AND q.lost_recheck_count = 0 OR
                          coalesce(q.last_crawled_at, q.first_discovered_at) <= CAST(:now AS timestamptz)
                              - make_interval(secs => CAST(:days AS double precision) * 86400 * power(2, q.lost_recheck_count))))
    """), {"now": now, "maxl": settings.crawlee_lost_recheck_max, "days": settings.crawlee_lost_recheck_days})
    return rec.rowcount, due.rowcount + rev.rowcount + lost.rowcount


async def lease(s: AsyncSession, worker_id: str, now: datetime, settings: Settings) -> list[CrawlQueue]:
    """Atomically claim a fair, polite batch. Candidate choice is index-driven and per business (one business
    cannot take the whole batch); the claim itself is UPDATE ... FOR UPDATE SKIP LOCKED, so two workers never
    get the same row. With the central scheduler on, the active turns are share-locked first and stay locked until commit, so a
    business that stops being eligible cannot be leased by a stale check (tick() row-locks the turns before it yields them)."""
    if settings.scheduler_enabled:
        await lock_active_turns(s)
    cand = (await s.execute(text("""
        WITH active AS (SELECT business_id, count(*) AS n FROM crawl_queue WHERE status IN ('leased','running') GROUP BY 1)
        SELECT c.id, c.business_id, c.referring_domain, (CASE WHEN bs.priority_done_at IS NULL THEN coalesce(bs.priority, 0) ELSE 0 END) AS prio
        FROM businesses b LEFT JOIN active a ON a.business_id = b.id
        LEFT JOIN business_schedule bs ON bs.business_id = b.id
        CROSS JOIN LATERAL (
            SELECT q.id, q.business_id, q.referring_domain, q.priority, q.next_crawl_at FROM crawl_queue q
            WHERE q.business_id = b.id AND q.status IN ('pending','retry_wait') AND q.next_crawl_at <= :now
              AND NOT EXISTS (SELECT 1 FROM domain_throttle t WHERE t.domain = q.referring_domain AND t.blocked_until > :now)  -- 429 back-off
            ORDER BY q.priority DESC, q.next_crawl_at, q.id
            LIMIT GREATEST(:cap - COALESCE(a.n, 0), 0)) c
        WHERE NOT CAST(:gate AS boolean) OR """ + gate_sql("c.business_id") + """  -- central scheduler: only businesses holding a turn
        ORDER BY (CASE WHEN bs.priority_done_at IS NULL THEN coalesce(bs.priority, 0) ELSE 0 END) DESC, b.id, c.priority DESC, c.next_crawl_at, c.id  -- keeps each business's own URL order
    """), {"now": now, "cap": settings.crawlee_max_leased_per_business, "gate": settings.scheduler_enabled})).all()
    busy = {r[0] for r in (await s.execute(text(
        "SELECT DISTINCT referring_domain FROM crawl_queue WHERE status IN ('leased','running')"))).all()}
    # round-robin across businesses, then per-domain politeness cap
    tiers: dict[int, dict[int, list]] = {}  # priority -> business -> rows: higher tiers are served first, round-robin inside a tier
    for c in cand:
        tiers.setdefault(c.prio, {}).setdefault(c.business_id, []).append(c)
    picked, per_dom = [], {}
    for prio in sorted(tiers, reverse=True):
        lanes = tiers[prio]
        while lanes and len(picked) < settings.crawlee_batch_size:
            for b in list(lanes):
                c = lanes[b].pop(0) if lanes[b] else None
                if not lanes[b]:
                    del lanes[b]
                if c is None or c.referring_domain in busy:
                    continue
                if per_dom.get(c.referring_domain, 0) >= settings.crawlee_per_domain_batch:
                    continue
                per_dom[c.referring_domain] = per_dom.get(c.referring_domain, 0) + 1
                picked.append(c.id)
                if len(picked) >= settings.crawlee_batch_size:
                    break
    if not picked:
        return []
    sub = (select(CrawlQueue.id).where(CrawlQueue.id.in_(picked), CrawlQueue.status.in_(ELIGIBLE), CrawlQueue.next_crawl_at <= now)
           .with_for_update(skip_locked=True))
    stmt = (update(CrawlQueue).where(CrawlQueue.id.in_(sub))
            .values(status="leased", lease_owner=worker_id, lease_expires_at=now + timedelta(seconds=settings.crawlee_lease_seconds),
                    lease_gen=CrawlQueue.lease_gen + 1)  # new fencing token: every older lease on this row is now stale
            .returning(CrawlQueue))
    return list((await s.execute(stmt)).scalars().all())


async def renew(s: AsyncSession, worker_id: str, leases: dict[int, int], settings: Settings) -> set[int]:
    """Heartbeat: extend the lease of every row this worker still owns under the SAME lease_gen (database clock). Returns the ids renewed;
    anything missing is lost to this worker (expired, re-leased, fenced, or its business is no longer allowed to run) and must not be worked on.
    An active turn may always renew; a draining one only inside its bounded drain window, so a yielding business cannot extend ownership forever."""
    pairs = {i: g for i, g in leases.items() if _valid_token(worker_id, g)}
    if not pairs:
        return set()
    gate = settings.scheduler_enabled
    res = await s.execute(text("""
        UPDATE crawl_queue q SET lease_expires_at = clock_timestamp() + make_interval(secs => CAST(:ls AS double precision))
        FROM unnest(CAST(:ids AS bigint[]), CAST(:gens AS bigint[])) AS v(id, gen)
        WHERE q.id = v.id AND q.lease_gen = v.gen AND q.lease_owner = :w AND q.status IN ('leased','running') AND q.lease_expires_at > clock_timestamp()
          AND (NOT CAST(:gate AS boolean) OR EXISTS (SELECT 1 FROM execution_turns t WHERE t.business_id = q.business_id AND (t.status = 'active' OR
                (t.status = 'draining' AND t.drain_started_at > clock_timestamp() - make_interval(secs => CAST(:dd AS double precision))))))
        RETURNING q.id"""), {"ls": settings.crawlee_lease_seconds, "ids": list(pairs), "gens": list(pairs.values()), "w": worker_id,
                             "gate": gate, "dd": settings.scheduler_drain_seconds})
    return {r[0] for r in res}


def _valid_token(worker_id: str | None, lease_gen: int | None) -> bool:
    return bool(worker_id) and isinstance(lease_gen, int) and not isinstance(lease_gen, bool) and lease_gen > 0


def _owned(worker_id: str | None, lease_gen: int | None) -> list:
    """Extra WHERE for a fenced write: only the exact active lease that was granted (missing token fails closed)."""
    if not _valid_token(worker_id, lease_gen):
        return [false()]
    return [
        CrawlQueue.lease_owner == worker_id,
        CrawlQueue.lease_gen == lease_gen,
        CrawlQueue.status.in_(("leased", "running")),
    ]


async def hold(s: AsyncSession, queue_id: int, worker_id: str, lease_gen: int) -> bool:
    """First statement of every result transaction: acquire the queue row lock first, then evaluate lease ownership,
    active state, and expiry using the authoritative PostgreSQL clock after acquiring the lock. The lock lasts until
    commit, so recovery / a new lease cannot slip in between this check and the dependent writes (False = stale)."""
    if not _valid_token(worker_id, lease_gen):
        return False
    row = (await s.execute(
        select(CrawlQueue.lease_owner, CrawlQueue.lease_gen, CrawlQueue.status, CrawlQueue.lease_expires_at)
        .where(CrawlQueue.id == queue_id)
        .with_for_update()
    )).first()
    if row is None:
        return False
    db_now = (await s.execute(select(func.clock_timestamp()))).scalar_one()
    return (
        row.lease_owner == worker_id
        and row.lease_gen == lease_gen
        and row.status in ("leased", "running")
        and row.lease_expires_at is not None
        and row.lease_expires_at > db_now
    )


async def mark_running(s: AsyncSession, queue_id: int, worker_id: str, now: datetime, settings: Settings,
                       lease_gen: int) -> bool:
    if not await hold(s, queue_id, worker_id, lease_gen):
        return False
    await s.execute(update(CrawlQueue).where(CrawlQueue.id == queue_id, *_owned(worker_id, lease_gen))
                    .values(status="running", lease_expires_at=now + timedelta(seconds=settings.crawlee_lease_seconds)))
    return True


async def release_unfinished(s: AsyncSession, worker_id: str, queue_ids: list[int], lease_gen: dict[int, int]) -> int:
    """Graceful shutdown: leased-but-unprocessed rows go straight back to the queue (only under the active, unexpired
    lease_gen they were claimed with). Missing lease_gen fails closed."""
    if not queue_ids or not worker_id or not lease_gen:
        return 0
    pairs = {qid: lease_gen.get(qid) for qid in queue_ids if _valid_token(worker_id, lease_gen.get(qid))}
    if not pairs:
        return 0
    rows = (await s.execute(
        select(CrawlQueue.id, CrawlQueue.lease_owner, CrawlQueue.lease_gen, CrawlQueue.status, CrawlQueue.lease_expires_at)
        .where(CrawlQueue.id.in_(sorted(pairs)))
        .order_by(CrawlQueue.id)
        .with_for_update()
    )).all()
    if not rows:
        return 0
    db_now = (await s.execute(select(func.clock_timestamp()))).scalar_one()
    owned_ids = [
        r.id for r in rows
        if r.lease_owner == worker_id
        and r.lease_gen == pairs.get(r.id)
        and r.status in ("leased", "running")
        and r.lease_expires_at is not None
        and r.lease_expires_at > db_now
    ]
    if not owned_ids:
        return 0
    res = await s.execute(
        update(CrawlQueue)
        .where(CrawlQueue.id.in_(owned_ids))
        .values(status="pending", lease_owner=None, lease_expires_at=None)
    )
    return res.rowcount or 0


async def defer(s: AsyncSession, queue_id: int, until: datetime, worker_id: str, lease_gen: int) -> bool:
    """Politeness wait (crawl-delay / 429 window): back to the queue for later, no attempt consumed."""
    if not await hold(s, queue_id, worker_id, lease_gen):
        return False
    await s.execute(update(CrawlQueue).where(CrawlQueue.id == queue_id, *_owned(worker_id, lease_gen)).values(
        status="pending", lease_owner=None, lease_expires_at=None, next_crawl_at=until))
    return True


async def requeue_for_js(s: AsyncSession, queue_id: int, worker_id: str, lease_gen: int, now: datetime) -> bool:
    """Hand a static HTML shell back to the queue for Playwright rendering under the active, unexpired lease."""
    if not await hold(s, queue_id, worker_id, lease_gen):
        return False
    await s.execute(update(CrawlQueue).where(CrawlQueue.id == queue_id, *_owned(worker_id, lease_gen)).values(
        render_js=True, status="pending", lease_owner=None, lease_expires_at=None, next_crawl_at=now))
    return True


async def finish(s: AsyncSession, queue_id: int, *, outcome: str, http_status: int | None, error: str | None, now: datetime,
                 retry_count: int, settings: Settings, worker_id: str, lease_gen: int,
                 retry_after: float | None = None, recheck_after: timedelta | None = None, unclean: bool = False) -> str:
    """Move a queue row to its next state after an attempt and return that state.
    ok -> completed (rescheduled for re-crawl) | transient -> retry_wait with exponential backoff (or failed once
    retries are used up) | 401/403/451/robots -> blocked | 404/410/non-HTML -> skipped | other -> failed.
    Only applies to the exact active, unexpired lease; missing/stale/expired leases fail closed and return "stale"."""
    if not await hold(s, queue_id, worker_id, lease_gen):
        return "stale"
    values: dict = {"lease_owner": None, "lease_expires_at": None, "last_crawled_at": now, "last_http_status": http_status,
                    "last_error": error}
    if outcome == "ok":
        values.update(status="completed", retry_count=0, next_crawl_at=now + timedelta(days=settings.crawlee_recrawl_days),
                      last_error=None, dead_count=0)
        rc = (await s.execute(select(CrawlQueue.reverify_count).where(CrawlQueue.id == queue_id))).scalar_one()
        if recheck_after is not None:  # a clean miss awaiting its confirming observation
            values.update(next_crawl_at=now + recheck_after, reverify_count=0)
        elif unclean and rc < settings.crawlee_reverify_max:  # known source page we could not validate: look again, bounded + doubling
            values.update(next_crawl_at=now + timedelta(days=settings.crawlee_reverify_days * 2 ** rc), reverify_count=rc + 1)
        elif not unclean:
            values.update(reverify_count=0)
    elif outcome == "gone":  # definitive 404/410 on a page with stored backlinks: needs a confirming repeat, then terminal
        n = (await s.execute(select(CrawlQueue.dead_count).where(CrawlQueue.id == queue_id))).scalar_one() + 1
        if n >= settings.crawlee_confirm_misses:
            values.update(status="skipped", dead_count=n)
        else:
            values.update(status="retry_wait", dead_count=n, next_crawl_at=now + timedelta(hours=settings.crawlee_confirm_interval_hours))
    elif outcome in ("timeout", "error", "http_transient"):
        n = retry_count + 1
        if n > settings.crawlee_max_retries:
            values.update(status="failed", retry_count=n)
        else:
            wait = settings.crawlee_retry_backoff_seconds * 2 ** (n - 1)
            if retry_after is not None:  # 429 Retry-After wins when it asks for longer than our own back-off
                wait = max(wait, min(retry_after, settings.crawlee_retry_after_cap))
            values.update(status="retry_wait", retry_count=n, next_crawl_at=now + timedelta(seconds=wait))
    elif outcome == "blocked":
        values.update(status="blocked")
    elif outcome == "skipped":
        values.update(status="skipped")
    else:
        values.update(status="failed")
    res = await s.execute(update(CrawlQueue).where(CrawlQueue.id == queue_id, *_owned(worker_id, lease_gen)).values(**values))
    return "stale" if res.rowcount == 0 else values["status"]
