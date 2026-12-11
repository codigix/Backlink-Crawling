"""Discovery batch coordinator: search -> crawl EVERYTHING descended from the results -> next, different search.

All state lives in PostgreSQL (discovery_batches, pipeline_states, crawl_queue.batch_id), so any worker can run it and a
restart simply continues. At most one batch per business is open at a time (partial unique index), and a batch only
completes when no crawl job that descends from it is pending, leased, running or waiting for a retry."""
import logging
from datetime import datetime, timedelta

from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import Settings
from app.core.logging import log
from app.crawler.extractor import reg_domain_of_url
from app.crawler.pubdate import parse_date
from app.integrations.base import ProviderAuthError, ProviderBalanceError, ProviderError, ProviderRateLimited
from app.integrations.keenable import KeenableClient
from app.integrations.llm import LLMClient
from app.models import Business, BusinessProfile, BusinessSearchQuery, DiscoveryBatch, PipelineState
from app.repositories import crawl_queue_repository as queue
from app.services import query_rotation, query_service, result_filter, scheduler
from app.services.crawl_service import make_item
from app.services.profile_service import BusinessProfileModel
from app.services.sync_service import utcnow

logger = logging.getLogger(__name__)
OPEN_BATCH = ("SEARCH_PENDING", "SEARCHING", "SEARCH_COMPLETED", "CRAWLING")
OPEN_JOB = ("pending", "leased", "running", "retry_wait")  # NOT terminal: a retry_wait job will run again
MAX_QUERY_ATTEMPTS = 3


# ---------------- state helpers ----------------

async def ensure_state(s, business_id: int, resume: bool = False) -> None:
    """Create the loop state (RUNNING). resume=True also restarts a paused/exhausted/errored loop."""
    await s.execute(pg_insert(PipelineState).values(business_id=business_id, status="RUNNING")
                    .on_conflict_do_nothing(index_elements=["business_id"]))
    if resume:
        await set_state(s, business_id, "RUNNING", None, reset=True)


async def set_state(s, business_id: int, status: str, reason: str | None, reset: bool = False, **extra) -> None:
    vals = {"status": status, "reason": reason, "updated_at": utcnow(), **extra}
    if reset:
        vals.update(consecutive_empty_batches=0, consecutive_errors=0, next_attempt_at=None)
    await s.execute(update(PipelineState).where(PipelineState.business_id == business_id).values(**vals))


# ---------------- main entry ----------------

async def coordinate_once(sf: async_sessionmaker, settings: Settings, llm: LLMClient | None, keenable: KeenableClient | None,
                          now: datetime | None = None) -> int:
    """One pass over the businesses that need attention. Returns the number of actions taken (0 = idle)."""
    now = now or utcnow()
    async with sf() as s:
        # Only businesses the coordinator can act on take a slot of the limit: the seat holder (not held), or one whose open batch
        # needs housekeeping that authorizes no new work (finish a CRAWLING batch with no open crawl rows, recover an expired search lease).
        rows = (await s.execute(text("""
            SELECT st.business_id, st.status, st.next_attempt_at FROM pipeline_states st
            LEFT JOIN business_schedule bs ON bs.business_id = st.business_id
            WHERE (st.status IN ('RUNNING', 'EXHAUSTED') OR EXISTS (SELECT 1 FROM discovery_batches b WHERE b.business_id = st.business_id
                                                   AND b.status IN ('SEARCH_PENDING','SEARCHING','SEARCH_COMPLETED','CRAWLING')))
              AND (NOT CAST(:gate AS boolean)
                   OR (NOT coalesce(bs.held, false) AND """ + scheduler.gate_sql("st.business_id") + """)
                   OR EXISTS (SELECT 1 FROM discovery_batches b WHERE b.business_id = st.business_id
                              AND ((b.status = 'CRAWLING' AND NOT EXISTS (SELECT 1 FROM crawl_queue q WHERE q.batch_id = b.id
                                                                          AND q.depth <= :rd AND q.status IN ('pending','leased','running','retry_wait')))
                                   OR (b.status = 'SEARCHING' AND b.lease_expires_at < :now))))
            ORDER BY (CASE WHEN bs.priority_done_at IS NULL THEN coalesce(bs.priority, 0) ELSE 0 END) DESC, st.last_batch_completed_at NULLS FIRST, st.business_id LIMIT :n"""),
                                 {"n": settings.coordinator_businesses_per_tick, "gate": settings.scheduler_enabled, "now": now,
                                  "rd": settings.discovery_batch_required_depth})).all()
    actions = 0
    for bid, status, next_attempt in rows:
        try:
            actions += await step_business(sf, settings, llm, keenable, bid, status, next_attempt, now)
        except Exception as e:  # noqa: BLE001 - one business must not stop the others
            log(logger, "coordinator step failed", level=logging.ERROR, business_id=bid, error=repr(e)[:300])
    return actions


async def step_business(sf, settings, llm, keenable, bid: int, status: str, next_attempt: datetime | None, now: datetime) -> int:
    if status == "EXHAUSTED":  # legacy terminal state (older versions stopped at a lifetime page/query cap): it never ends discovery now
        async with sf() as s, s.begin():
            await set_state(s, bid, "RUNNING", "resumed: exhaustion is no longer a terminal state", reset=True)
        log(logger, "business resumed from legacy EXHAUSTED", business_id=bid)
        status, next_attempt = "RUNNING", None
    async with sf() as s:
        batch = (await s.execute(select(DiscoveryBatch).where(DiscoveryBatch.business_id == bid,
                                                              DiscoveryBatch.status.in_(OPEN_BATCH)))).scalar_one_or_none()
    if batch is not None:
        if batch.status == "CRAWLING":
            return int(await try_complete(sf, settings, batch.id, now))  # finishing never needs the pause/backoff gates
        if status != "RUNNING" or (next_attempt and next_attempt > now):
            return 0
        if batch.status == "SEARCHING":
            if batch.lease_expires_at and batch.lease_expires_at < now:  # the searching worker died: search again
                async with sf() as s, s.begin():
                    await s.execute(update(DiscoveryBatch).where(DiscoveryBatch.id == batch.id, DiscoveryBatch.status == "SEARCHING")
                                    .values(status="SEARCH_PENDING", lease_expires_at=None))
                return 1
            return 0
        if not await scheduler.is_active(sf, settings, bid):  # no turn (preempted/blocked/waiting): no new Keenable request
            return 0
        return int(await run_search(sf, settings, keenable, batch, now, llm))
    if status != "RUNNING" or (next_attempt and next_attempt > now):
        return 0
    if not await scheduler.is_active(sf, settings, bid):
        return 0
    return int(await start_next_batch(sf, settings, llm, bid, now))


# ---------------- starting a batch ----------------

async def _wait(sf, bid: int, reason: str, until: datetime) -> bool:
    """Temporary wait (cooldown / backpressure). The business stays RUNNING and resumes by itself at `until`; never a terminal state."""
    async with sf() as s, s.begin():
        await set_state(s, bid, "RUNNING", reason, next_attempt_at=until)
    log(logger, "discovery waiting", business_id=bid, reason=reason, until=until.isoformat())
    return False


async def start_next_batch(sf, settings: Settings, llm, bid: int, now: datetime) -> bool:
    async with sf() as s:
        biz = await s.get(Business, bid)
        prof = (await s.execute(select(BusinessProfile).where(BusinessProfile.business_id == bid, BusinessProfile.is_current))).scalar_one_or_none()
        if biz is None or prof is None:
            return False  # profile job not finished yet
        open_jobs = (await s.execute(text("SELECT count(*) FROM crawl_queue WHERE business_id = :b AND provider <> 'verification' "
                                          "AND status IN ('pending','leased','running','retry_wait')"), {"b": bid})).scalar_one()
        today = (await s.execute(text("SELECT count(*) FROM discovery_batches WHERE started_at >= date_trunc('day', CAST(:n AS timestamptz))"), {"n": now})).scalar_one()
        total_q = (await s.execute(text("SELECT count(*) FROM business_search_queries WHERE business_id = :b AND profile_hash = :h"),
                                   {"b": bid, "h": prof.profile_hash})).scalar_one()
    if today >= settings.keenable_daily_request_limit:
        return False  # wait for tomorrow; not an error and not exhaustion
    if open_jobs >= settings.crawlee_max_queued_per_business:  # backpressure: resumes automatically as the workers drain the queue
        return await _wait(sf, bid, f"waiting: crawl backlog {open_jobs}/{settings.crawlee_max_queued_per_business}", now + timedelta(seconds=30))

    async with sf() as s, s.begin():  # idempotent: the unique index ignores queries already saved
        await query_service.save_queries(s, bid, prof.profile_hash, query_service.domain_queries(biz.normalized_domain, BusinessProfileModel.model_validate(prof.profile)), now, profile_id=prof.id)
    query = await _next_query(sf, bid, prof.profile_hash)
    if query is None and total_q < settings.discovery_max_queries_per_profile and await query_rotation.saturated(sf, settings, bid, prof.profile_hash):
        log(logger, "DISCOVERY_SATURATED: last query batch under DISCOVERY_MIN_BATCH_YIELD, no new queries generated", business_id=bid)
    elif query is None and total_q < settings.discovery_max_queries_per_profile:
        async with sf() as s:
            existing = [(r[0], r[1]) for r in (await s.execute(select(BusinessSearchQuery.normalized_query, BusinessSearchQuery.category)
                        .where(BusinessSearchQuery.business_id == bid, BusinessSearchQuery.profile_hash == prof.profile_hash))).all()]
        room = settings.discovery_max_queries_per_profile - total_q
        fresh = await query_rotation.generate_more(llm, BusinessProfileModel.model_validate(prof.profile), biz.normalized_domain,
                                                   settings, existing, min(settings.discovery_more_queries_per_call, room),
                                                   await query_rotation.type_stats(sf, bid))
        async with sf() as s, s.begin():
            await query_service.save_queries(s, bid, prof.profile_hash, fresh, now, profile_id=prof.id)  # fingerprint-deduplicated
        query = await _next_query(sf, bid, prof.profile_hash)
    if query is None:  # nothing new to ask: re-run the least recently used query once its cooldown has passed
        query, ready_at = await _reuse_after_cooldown(sf, settings, bid, prof.profile_hash, now)
        if query is None:
            return await _wait(sf, bid, "waiting: all queries used, next rediscovery cooldown ends " + (f"{ready_at:%Y-%m-%d %H:%M} UTC" if ready_at else "(none yet)"),
                               ready_at or now + timedelta(hours=1))
    try:
        async with sf() as s, s.begin():
            if settings.scheduler_enabled and not await scheduler.require_active(s, bid):
                return False  # the turn ended after the coordinator's check: no new batch
            number = ((await s.execute(select(DiscoveryBatch.batch_number).where(DiscoveryBatch.business_id == bid)
                                       .order_by(DiscoveryBatch.batch_number.desc()).limit(1))).scalar() or 0) + 1
            batch = DiscoveryBatch(business_id=bid, profile_id=prof.id, query_id=query.id, batch_number=number, status="SEARCH_PENDING",
                                   page_budget=settings.page_budget)
            s.add(batch)
            await s.flush()
            await s.execute(update(BusinessSearchQuery).where(BusinessSearchQuery.id == query.id)
                            .values(status="running", batch_id=batch.id))
    except IntegrityError:  # another coordinator opened a batch first: fine, theirs is the one
        return False
    log(logger, "NEXT_KEENABLE_SEARCH_STARTED -> NEW_BATCH_CREATED", business_id=bid, domain=biz.normalized_domain, batch=number,
        query_id=query.id, query=query.query, page_budget=settings.page_budget, open_jobs=open_jobs,
        rediscovery=bool(query.is_rediscovery))
    return True


async def _reuse_after_cooldown(sf, settings: Settings, bid: int, profile_hash: str, now: datetime):
    """-> (query flipped back to pending, None) or (None, when the first cooldown ends). The conditional UPDATE is the atomic claim."""
    cooldown = timedelta(hours=settings.discovery_query_cooldown_hours)
    async with sf() as s, s.begin():
        row = (await s.execute(select(BusinessSearchQuery).where(
            BusinessSearchQuery.business_id == bid, BusinessSearchQuery.profile_hash == profile_hash, BusinessSearchQuery.status == "done")
            .order_by(BusinessSearchQuery.executed_at.nulls_first(), BusinessSearchQuery.id).limit(1))).scalar_one_or_none()
        if row is None:
            return None, None
        ready = (row.executed_at or now) + cooldown
        if ready > now:
            return None, ready
        got = (await s.execute(update(BusinessSearchQuery).where(BusinessSearchQuery.id == row.id, BusinessSearchQuery.status == "done")
                               .values(status="pending", attempts=0, is_rediscovery=True).returning(BusinessSearchQuery.id))).scalar_one_or_none()
        if got is None:
            return None, now + timedelta(seconds=30)
    return await _next_query(sf, bid, profile_hash), None


MAX_CONSECUTIVE_DOMAIN_BATCHES = 2  # then another category gets a turn


async def _next_query(sf, bid: int, profile_hash: str):
    """Static type rank, adjusted by how each query type has performed for THIS business (unique verified referring domains)."""
    async with sf() as s:
        rows = (await s.execute(select(BusinessSearchQuery).where(
            BusinessSearchQuery.business_id == bid, BusinessSearchQuery.profile_hash == profile_hash,
            BusinessSearchQuery.status == "pending").order_by(BusinessSearchQuery.priority_rank, BusinessSearchQuery.id))).scalars().all()
    if len(rows) < 2:
        return rows[0] if rows else None
    async with sf() as s:  # restart-safe: the rotation is derived from the batch history, not from memory
        last = (await s.execute(text("SELECT q.category FROM discovery_batches b JOIN business_search_queries q ON q.id = b.query_id "
                                     "WHERE b.business_id = :b ORDER BY b.batch_number DESC LIMIT :n"),
                                {"b": bid, "n": MAX_CONSECUTIVE_DOMAIN_BATCHES})).scalars().all()
    if len(last) == MAX_CONSECUTIVE_DOMAIN_BATCHES and all(c == "domain" for c in last) and any(r.category != "domain" for r in rows):
        rows = [r for r in rows if r.category != "domain"]  # domain had its turns; it is eligible again after the next other batch
    stats = await query_rotation.type_stats(sf, bid)
    return min(rows, key=lambda r: (r.priority_rank + query_rotation.rank_adjustment(stats, r.category), r.id))


# ---------------- searching ----------------

def _backoff(settings: Settings, n: int) -> timedelta:
    return timedelta(minutes=min(settings.search_backoff_base_minutes * 2 ** max(n - 1, 0), settings.search_backoff_max_minutes))


async def run_search(sf, settings: Settings, keenable: KeenableClient | None, batch: DiscoveryBatch, now: datetime, llm: LLMClient | None = None) -> bool:
    if keenable is None:
        return False
    async with sf() as s, s.begin():  # atomic claim: only one worker searches a batch
        if settings.scheduler_enabled and not await scheduler.require_active(s, batch.business_id):
            return False  # the turn ended after the coordinator's check: no Keenable request
        claimed = (await s.execute(update(DiscoveryBatch).where(DiscoveryBatch.id == batch.id, DiscoveryBatch.status == "SEARCH_PENDING")
                                   .values(status="SEARCHING", started_at=now, lease_expires_at=now + timedelta(seconds=settings.search_lease_seconds))
                                   .returning(DiscoveryBatch.id))).scalar_one_or_none()
        if claimed is None:
            return False
        q = await s.get(BusinessSearchQuery, batch.query_id)
        biz = await s.get(Business, batch.business_id)
        prow = await s.get(BusinessProfile, batch.profile_id) if batch.profile_id else None
    prof = BusinessProfileModel.model_validate(prow.profile) if prow else BusinessProfileModel(domain=biz.normalized_domain)
    try:  # q.query stays the original; only what is sent is adapted to what Keenable honours (see query_service.format_query)
        hits = await keenable.search(query_service.format_query(q.query, settings), settings.discovery_results_per_query,
                                     exclude_domains=[biz.normalized_domain])
    except (ProviderAuthError, ProviderBalanceError) as e:  # needs a human: stop the loop, keep everything else intact
        await _release(sf, batch, q, now)
        async with sf() as s, s.begin():
            await set_state(s, batch.business_id, "ERROR", f"keenable {e.code}: fix credentials/credits, then POST .../resume")
        return True
    except ProviderError as e:
        await _release(sf, batch, q, now)
        async with sf() as s, s.begin():
            n = (await s.execute(select(PipelineState.consecutive_errors).where(PipelineState.business_id == batch.business_id))).scalar() or 0
            await set_state(s, batch.business_id, "RUNNING", f"keenable {e.code}; backing off", consecutive_errors=n + 1,
                            next_attempt_at=now + _backoff(settings, n + 1))
            if not isinstance(e, ProviderRateLimited) and e.code == "provider_error":  # a rejected query, not an outage
                attempts = q.attempts + 1
                await s.execute(update(BusinessSearchQuery).where(BusinessSearchQuery.id == q.id).values(
                    attempts=attempts, error_code=e.code, status="failed" if attempts >= MAX_QUERY_ATTEMPTS else "pending"))
                if attempts >= MAX_QUERY_ATTEMPTS:
                    await s.execute(update(DiscoveryBatch).where(DiscoveryBatch.id == batch.id)
                                    .values(status="FAILED", completed_at=now, error=f"query failed: {e.code}"))
        return True

    items, rejected = [], []  # every result is either queued or rejected WITH a reason (results = rejected + distinct + repeats)
    from app.utils.fingerprint import url_key
    from app.services.crawl_service import url_rejection
    aliases = {d for (d,) in (await _aliases(sf, biz.id))} | {biz.normalized_domain}
    seen_keys: set[str] = set()
    cands: list = []  # Stage A survivors: (hit, queue item)
    base = query_rotation.CRAWL_PRIORITY.get(q.category, 40) - (query_rotation.REDISCOVERY_PENALTY if q.is_rediscovery else 0)
    for h in hits:
        if reg_domain_of_url(h.url) in aliases:
            rejected.append({"url": h.url, "reason": "own_domain"})
            continue
        if (why := url_rejection(h.url)):
            rejected.append({"url": h.url, "reason": why})
            continue
        key = url_key(h.url)
        if key in seen_keys:
            rejected.append({"url": h.url, "reason": "duplicate_in_results"})
            continue
        seen_keys.add(key)
        it = make_item(h.url, provider="keenable", priority=max(base, 5), depth=0, source_ref=f"q:{q.id}", query_id=q.id,
                       title=h.title, snippet=h.snippet, published_at=parse_date(h.published_at, now), batch_id=batch.id)
        if it:
            cands.append((h, it))
    if cands:  # already crawled (or definitively failed) for this business: nothing to gain from queueing it again
        async with sf() as s:
            done = {r[0] for r in (await s.execute(text(
                "SELECT canonical_url FROM crawl_queue WHERE business_id = :b AND canonical_url = ANY(:k) "
                "AND status IN ('completed','failed','skipped','blocked')"), {"b": biz.id, "k": [it.canonical_url for _, it in cands]})).all()}
        rejected += [{"url": h.url, "reason": "already_processed"} for h, it in cands if it.canonical_url in done]
        items += [it for _, it in cands if it.canonical_url in done]  # never re-crawled: enqueue only records this query's attribution
        cands = [(h, it) for h, it in cands if it.canonical_url not in done]
    relevant = 0
    if cands:  # Stage B: deterministic scoring, the LLM only for what the rules cannot settle
        labels = await result_filter.classify_all([h for h, _ in cands], q.category, prof, biz.normalized_domain, llm, settings)
        for (h, it), label in zip(cands, labels):
            if label == result_filter.IRRELEVANT:
                rejected.append({"url": h.url, "reason": "irrelevant"})
                continue
            it.priority = max(it.priority + result_filter.PRIORITY_DELTA[label], 5)
            relevant += label != result_filter.UNCERTAIN
            items.append(it)
    distinct = len({i.canonical_url for i in items})
    async with sf() as s, s.begin():
        new_pages, new_rows = await queue.enqueue(s, biz.id, items, now, settings)
        await s.execute(update(BusinessSearchQuery).where(BusinessSearchQuery.id == q.id).values(
            status="done", attempts=q.attempts + 1, results_count=len(hits), new_urls_count=new_pages, relevant_count=relevant,
            error_code=None, executed_at=now))
        nothing = new_rows == 0
        await s.execute(update(DiscoveryBatch).where(DiscoveryBatch.id == batch.id).values(
            status="COMPLETED" if nothing else "CRAWLING", results_received=len(hits), rejected=rejected, duplicate_urls=max(distinct - new_pages, 0),
            unique_urls_discovered=new_pages, crawl_jobs_created=new_rows, lease_expires_at=None,
            completed_at=now if nothing else None))
        await _after_search(s, settings, biz.id, new_pages, now, finished=nothing)
    print(f"\n=== Keenable | {biz.normalized_domain} | batch {batch.batch_number} | query: {q.query!r} | {len(hits)} results ({new_pages} new) ===", flush=True)
    for h in hits:
        print(f"  - {h.url}  [{(h.title or '')[:70]}]", flush=True)
    if rejected:
        print(f"  rejected {len(rejected)}: " + ", ".join(f"{r['reason']}({r['url'][:60]})" for r in rejected[:10]), flush=True)
    log(logger, "batch searched", business_id=biz.id, batch=batch.batch_number, results=len(hits), new_urls=new_pages, rejected=len(rejected))
    return True


async def _aliases(sf, business_id: int):
    from app.models import BusinessTargetDomain
    async with sf() as s:
        return (await s.execute(select(BusinessTargetDomain.domain).where(BusinessTargetDomain.business_id == business_id))).all()


async def _release(sf, batch, q, now) -> None:
    async with sf() as s, s.begin():
        await s.execute(update(DiscoveryBatch).where(DiscoveryBatch.id == batch.id, DiscoveryBatch.status == "SEARCHING")
                        .values(status="SEARCH_PENDING", lease_expires_at=None))


async def _after_search(s, settings: Settings, bid: int, new_pages: int, now: datetime, finished: bool) -> None:
    """Consecutive batches that found no new URL count toward exhaustion (the business is never disabled)."""
    st = (await s.execute(select(PipelineState).where(PipelineState.business_id == bid))).scalar_one()
    empties = 0 if new_pages > 0 else st.consecutive_empty_batches + 1
    vals = {"consecutive_empty_batches": empties, "consecutive_errors": 0, "next_attempt_at": None, "reason": None}
    if finished:
        vals["last_batch_completed_at"] = now
    if empties >= settings.discovery_max_empty_batches:  # slow down (exponential, capped), never stop
        vals.update(reason=f"backing off: {empties} consecutive batches found no new URLs",
                    next_attempt_at=now + _backoff(settings, empties - settings.discovery_max_empty_batches + 1))
    await s.execute(update(PipelineState).where(PipelineState.business_id == bid).values(**vals, updated_at=now))


# ---------------- completion ----------------

async def try_complete(sf, settings: Settings, batch_id: int, now: datetime) -> bool:
    """Complete the batch iff no crawl job descended from it up to discovery_batch_required_depth can still run (deeper
    descendants keep crawling afterwards under the same batch_id; the per-batch page budget still bounds them). Counters are always refreshed.
    The batch row is locked, so two coordinators cannot both decide; children are inserted in the same transaction
    that finishes their parent, so a snapshot never shows 'parent done, children not there yet'."""
    async with sf() as s, s.begin():
        b = (await s.execute(select(DiscoveryBatch).where(DiscoveryBatch.id == batch_id).with_for_update())).scalar_one_or_none()
        if b is None or b.status != "CRAWLING":
            return False
        agg = (await s.execute(text("""
            SELECT count(*) AS created,
                   count(*) FILTER (WHERE status = 'completed') AS completed,
                   count(*) FILTER (WHERE status = 'failed') AS failed,
                   count(*) FILTER (WHERE depth <= :rd AND status IN ('pending','leased','running','retry_wait')) AS open
            FROM crawl_queue WHERE batch_id = :b"""), {"b": batch_id, "rd": settings.discovery_batch_required_depth})).one()
        bl = (await s.execute(text("""
            SELECT coalesce(sum(a.backlinks_found), 0), coalesce(sum(a.backlinks_inserted), 0)
            FROM crawl_attempts a JOIN crawl_queue q ON q.id = a.queue_id WHERE q.batch_id = :b"""), {"b": batch_id})).one()
        vals = dict(crawl_jobs_created=agg.created, crawl_jobs_completed=agg.completed, crawl_jobs_failed=agg.failed,
                    backlinks_discovered=int(bl[0]), unique_backlinks_inserted=int(bl[1]))
        if agg.open > 0:
            await s.execute(update(DiscoveryBatch).where(DiscoveryBatch.id == batch_id).values(**vals))
            return False
        final = ("FAILED" if agg.failed and not agg.completed and agg.failed == agg.created
                 else "PARTIAL_FAILURE" if agg.failed else "COMPLETED")
        await s.execute(update(DiscoveryBatch).where(DiscoveryBatch.id == batch_id).values(status=final, completed_at=now, **vals))
        await s.execute(update(PipelineState).where(PipelineState.business_id == b.business_id).values(last_batch_completed_at=now, updated_at=now))
    log(logger, "PAGE_BUDGET_REACHED" if b.budget_reached_at else "batch completed", business_id=b.business_id, batch=b.batch_number,
        status=final, pages_in_batch=agg.created, page_budget=b.page_budget, completed=agg.completed, failed=agg.failed,
        backlinks=int(bl[0]), new_backlinks=int(bl[1]))
    return True
