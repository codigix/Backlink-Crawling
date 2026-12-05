"""Pipeline control + read models for the API. Reads only PostgreSQL; start/pause/resume only change state."""
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models import BusinessProfile, PipelineRun, PipelineState
from app.repositories import backlink_repository
from app.repositories import business_repository as biz_repo
from app.schemas.business import Pagination
from app.schemas.pipeline import (BatchOut, BatchPage, ControlResponse, JobOut, JobPage, PipelineStatus, ProfileSummary,
                                  StartResponse, UrlOut, UrlPage)
from app.services import coordinator
from app.services import discovery_service as discovery
from app.services.backlink_service import resolve_business
from app.services.sync_service import utcnow
from app.utils.domain_normalizer import normalize_domain


async def start(sf: async_sessionmaker, settings: Settings, raw: str) -> StartResponse:
    """Idempotent. Creates the business if needed, starts (or resumes) the continuous discovery loop, and queues the
    profile job unless one is already live."""
    nd = normalize_domain(raw)
    async with sf() as s, s.begin():
        biz, _ = await biz_repo.get_or_create(s, nd.host, nd.registered_domain, raw.strip())
        held = (await s.execute(text("SELECT hold_reason FROM business_schedule WHERE business_id = :b AND held"), {"b": biz.id})).first()
        if held is not None:  # an admin hold is lifted only by /admin/scheduler/businesses/{domain}/resume, never by a normal start
            return StartResponse(status="held", domain=biz.normalized_domain, job_id=None, verification_urls_queued=0,
                                 message=f"Business is on admin hold ({held[0] or 'no reason given'}): nothing was queued. An admin must call /admin/scheduler/businesses/{biz.normalized_domain}/resume.")
        queued = await discovery.enqueue_job(s, biz.id, "profile", utcnow())
        await coordinator.ensure_state(s, biz.id, resume=True)
        job_id = (await s.execute(select(PipelineRun.id).where(
            PipelineRun.business_id == biz.id, PipelineRun.stage == "profile",
            PipelineRun.status.in_(("queued", "running"))))).scalar_one_or_none()
    seeded = await discovery.seed_verification(sf, settings, biz.id)
    msg = ("Pipeline queued. The worker (python -m app.workers.crawlee_worker) runs it continuously: search batch -> crawl "
           "everything from it -> next query." if queued else "A profile job for this business is already queued or running.")
    return StartResponse(status="queued" if queued else "already_running", domain=biz.normalized_domain, job_id=job_id,
                         verification_urls_queued=seeded, message=msg)


async def pause(sf: async_sessionmaker, raw: str) -> ControlResponse:
    """User stop: no NEW search starts. The batch being crawled is allowed to finish."""
    async with sf() as s, s.begin():
        biz = await resolve_business(s, raw)
        await coordinator.ensure_state(s, biz.id)
        await coordinator.set_state(s, biz.id, "PAUSED", "paused by user")
    return ControlResponse(domain=biz.normalized_domain, pipeline_status="PAUSED",
                           message="Paused: the current batch finishes crawling, no new search will start.")


async def resume(sf: async_sessionmaker, raw: str) -> ControlResponse:
    async with sf() as s, s.begin():
        biz = await resolve_business(s, raw)
        await coordinator.ensure_state(s, biz.id, resume=True)
    return ControlResponse(domain=biz.normalized_domain, pipeline_status="RUNNING", message="Resumed.")


async def _counts(s: AsyncSession, table: str, col: str, business_id: int) -> dict[str, int]:
    rows = (await s.execute(text(f"SELECT {col}, count(*) FROM {table} WHERE business_id = :b GROUP BY 1"), {"b": business_id})).all()
    return {r[0]: r[1] for r in rows}


async def status(s: AsyncSession, raw: str) -> PipelineStatus:
    b = await resolve_business(s, raw)
    prof = (await s.execute(select(BusinessProfile).where(BusinessProfile.business_id == b.id,
                                                          BusinessProfile.is_current))).scalar_one_or_none()
    state = (await s.execute(select(PipelineState).where(PipelineState.business_id == b.id))).scalar_one_or_none()
    discovered = (await s.execute(text("SELECT count(*) FROM discovered_pages WHERE business_id = :b"), {"b": b.id})).scalar_one()
    inserted = (await s.execute(text("SELECT coalesce(sum(records_inserted), 0) FROM sync_history "
                                     "WHERE business_id = :b AND provider = 'crawlee'"), {"b": b.id})).scalar_one()
    last = (await s.execute(text("""SELECT greatest((SELECT max(started_at) FROM crawl_attempts WHERE business_id = :b),
                                    (SELECT max(coalesce(completed_at, started_at, created_at)) FROM pipeline_runs WHERE business_id = :b))"""),
                            {"b": b.id})).scalar_one()
    active = [f"{r.stage}:{r.status}" for r in (await s.execute(select(PipelineRun).where(
        PipelineRun.business_id == b.id, PipelineRun.status.in_(("queued", "running"))))).scalars()]

    cur = (await s.execute(text("""SELECT b.batch_number, b.status, q.query, b.id, b.page_budget, b.budget_reached_at FROM discovery_batches b
        LEFT JOIN business_search_queries q ON q.id = b.query_id WHERE b.business_id = :b
        ORDER BY (b.status IN ('SEARCH_PENDING','SEARCHING','SEARCH_COMPLETED','CRAWLING')) DESC, b.batch_number DESC LIMIT 1"""),
                            {"b": b.id})).first()
    open_batch = cur is not None and cur.status in ("SEARCH_PENDING", "SEARCHING", "SEARCH_COMPLETED", "CRAWLING")
    agg = (await s.execute(text("""SELECT count(*) FILTER (WHERE status IN ('COMPLETED','PARTIAL_FAILURE','FAILED')),
                                   coalesce(sum(results_received), 0), coalesce(sum(unique_urls_discovered), 0)
                                   FROM discovery_batches WHERE business_id = :b"""), {"b": b.id})).one()
    executed = (await s.execute(text("SELECT count(*) FROM business_search_queries WHERE business_id = :b AND executed_at IS NOT NULL"),
                                {"b": b.id})).scalar_one()
    jobs = dict((await s.execute(text("SELECT status, count(*) FROM crawl_queue WHERE business_id = :b AND batch_id IS NOT NULL GROUP BY 1"),
                                 {"b": b.id})).all())
    bl = (await s.execute(text("""SELECT coalesce(sum(a.backlinks_found), 0), coalesce(sum(a.backlinks_inserted), 0)
        FROM crawl_attempts a JOIN crawl_queue q ON q.id = a.queue_id WHERE q.batch_id IS NOT NULL AND a.business_id = :b"""),
                           {"b": b.id})).one()

    if state is None:
        pstatus, nxt = "NOT_STARTED", "NOT_STARTED"
    elif state.status != "RUNNING":
        pstatus, nxt = state.status, state.status
    elif prof is None:
        pstatus, nxt = "PROFILING", "WAITING_FOR_PROFILE"
    else:
        pstatus = "RUNNING"
        nxt = ("WAITING_FOR_CURRENT_BATCH" if open_batch else
               f"BACKOFF_UNTIL {state.next_attempt_at:%Y-%m-%d %H:%M} UTC" if state.next_attempt_at else "READY_TO_START")
    in_batch = (await s.execute(text("SELECT count(*) FROM crawl_queue WHERE batch_id = :i AND provider <> 'verification'"),
                                {"i": cur.id})).scalar_one() if cur else 0
    lifetime = (await s.execute(text("SELECT count(*) FROM crawl_queue WHERE business_id = :b AND provider <> 'verification'"), {"b": b.id})).scalar_one()
    pending_q = (await s.execute(text("SELECT count(*) FROM business_search_queries WHERE business_id = :b AND status = 'pending'"), {"b": b.id})).scalar_one()
    if state is None:
        activity = "NOT_STARTED"
    elif state.status != "RUNNING":
        activity = state.status
    elif open_batch:
        activity = "SEARCHING" if cur.status in ("SEARCH_PENDING", "SEARCHING") else "CRAWLING_BATCH"
    elif state.next_attempt_at or (state.reason or "").startswith(("waiting", "backing")):
        activity = "WAITING"
    else:
        activity = "READY_TO_SEARCH"
    budget = cur.page_budget if cur else None
    p = prof.profile if prof else {}
    summary = ProfileSummary(version=prof.version, source=prof.source, model=prof.model, confidence=prof.confidence,
                             business_name=p.get("business_name"), primary_industry=p.get("primary_industry"),
                             services=p.get("services", []), created_at=prof.created_at,
                             last_confirmed_at=prof.last_confirmed_at) if prof else None
    return PipelineStatus(
        domain=b.normalized_domain, pipeline_status=pstatus, pipeline_reason=state.reason if state else None,
        current_batch=cur.batch_number if cur else None, current_query=cur.query if cur else None,
        current_batch_status=cur.status if cur else None, search_batches_completed=agg[0], search_queries_executed=executed,
        results_received=int(agg[1]), unique_urls_discovered=int(agg[2]),
        crawl_jobs_pending=jobs.get("pending", 0) + jobs.get("retry_wait", 0),
        crawl_jobs_running=jobs.get("leased", 0) + jobs.get("running", 0), crawl_jobs_completed=jobs.get("completed", 0),
        crawl_jobs_failed=jobs.get("failed", 0), unique_backlinks_discovered=int(bl[0]), unique_backlinks_inserted=int(bl[1]),
        next_batch_status=nxt, consecutive_empty_batches=state.consecutive_empty_batches if state else 0,
        next_attempt_at=state.next_attempt_at if state else None, activity=activity, page_budget_per_batch=budget,
        pages_in_current_batch=in_batch, pages_remaining_in_batch=max(budget - in_batch, 0) if budget else None,
        batch_budget_reached=bool(cur and cur.budget_reached_at), lifetime_pages=lifetime, lifetime_queries_executed=executed,
        pending_queries=pending_q,
        profile=summary, search_queries=await _counts(s, "business_search_queries", "status", b.id),
        discovered_urls=discovered, crawl_queue=await _counts(s, "crawl_queue", "status", b.id), backlinks_total=(await backlink_repository.link_counts(s, b.id))["total_link_count"],
        backlinks_by_status=await _counts(s, "backlink_records", "status", b.id),
        new_unique_records_inserted_by_crawler=int(inserted), last_activity_at=last, active_jobs=active)


async def urls(s: AsyncSession, raw: str, *, page: int, page_size: int) -> UrlPage:
    b = await resolve_business(s, raw)
    total = (await s.execute(text("SELECT count(*) FROM crawl_queue WHERE business_id = :b"), {"b": b.id})).scalar_one()
    rows = (await s.execute(text("""
        SELECT q.id, q.url, q.referring_domain, q.provider, q.depth, q.priority, q.status, q.retry_count, q.last_http_status,
               q.last_error, q.last_crawled_at, q.next_crawl_at, q.first_discovered_at, q.batch_id, q.page_id, p.title
        FROM crawl_queue q LEFT JOIN discovered_pages p ON p.id = q.page_id
        WHERE q.business_id = :b ORDER BY q.id DESC LIMIT :l OFFSET :o"""),
        {"b": b.id, "l": page_size, "o": (page - 1) * page_size})).mappings().all()
    via: dict[int, list[str]] = {}
    page_ids = [r["page_id"] for r in rows if r["page_id"]]
    if page_ids:  # one extra query for the whole page of results (no N+1)
        for r in (await s.execute(text("""
            SELECT d.page_id, d.provider, coalesce(sq.query, d.source_ref) AS via
            FROM discovered_page_sources d LEFT JOIN business_search_queries sq ON sq.id = d.query_id
            WHERE d.page_id = ANY(:ids) ORDER BY d.id"""), {"ids": page_ids})).all():
            via.setdefault(r.page_id, []).append(f"{r.provider}: {r.via}")
    items = [UrlOut(**{k: v for k, v in r.items() if k != "page_id"}, discovered_via=via.get(r["page_id"], [])) for r in rows]
    return UrlPage(domain=b.normalized_domain, pagination=Pagination.of(page, page_size, total), items=items)


async def jobs(s: AsyncSession, raw: str, *, page: int, page_size: int) -> JobPage:
    b = await resolve_business(s, raw)
    total = (await s.execute(text("SELECT count(*) FROM pipeline_runs WHERE business_id = :b"), {"b": b.id})).scalar_one()
    rows = (await s.execute(select(PipelineRun).where(PipelineRun.business_id == b.id)
                            .order_by(PipelineRun.id.desc()).limit(page_size).offset((page - 1) * page_size))).scalars().all()
    return JobPage(domain=b.normalized_domain, pagination=Pagination.of(page, page_size, total),
                   items=[JobOut.model_validate(r) for r in rows])


async def batches(s: AsyncSession, raw: str, *, page: int, page_size: int) -> BatchPage:
    b = await resolve_business(s, raw)
    total = (await s.execute(text("SELECT count(*) FROM discovery_batches WHERE business_id = :b"), {"b": b.id})).scalar_one()
    rows = (await s.execute(text("""
        SELECT d.id, d.batch_number, d.status, q.query, q.category AS query_category, d.results_received, d.duplicate_urls,
               d.unique_urls_discovered, d.crawl_jobs_created, d.crawl_jobs_completed, d.crawl_jobs_failed, d.backlinks_discovered,
               d.unique_backlinks_inserted, d.started_at, d.completed_at, d.error
        FROM discovery_batches d LEFT JOIN business_search_queries q ON q.id = d.query_id
        WHERE d.business_id = :b ORDER BY d.batch_number DESC LIMIT :l OFFSET :o"""),
        {"b": b.id, "l": page_size, "o": (page - 1) * page_size})).mappings().all()
    return BatchPage(domain=b.normalized_domain, pagination=Pagination.of(page, page_size, total),
                     items=[BatchOut(**dict(r)) for r in rows])


async def batch_coverage(s: AsyncSession, raw: str, batch_number: int) -> dict | None:
    """Reconciling accounting for one batch: search results -> rejected / queued -> crawl state -> per-page outcome -> backlinks.
    'pages' counts the LATEST attempt of every queue row descended from the batch (children included)."""
    b = await resolve_business(s, raw)
    d = (await s.execute(text("""SELECT id, status, results_received, unique_urls_discovered, duplicate_urls, crawl_jobs_created,
            coalesce(rejected, '[]'::jsonb) AS rejected FROM discovery_batches WHERE business_id = :b AND batch_number = :n"""),
                         {"b": b.id, "n": batch_number})).mappings().first()
    if d is None:
        return None
    queue = dict((await s.execute(text("SELECT status, count(*) FROM crawl_queue WHERE batch_id = :d GROUP BY 1"), {"d": d["id"]})).all())
    last = """SELECT DISTINCT ON (a.queue_id) a.* FROM crawl_attempts a JOIN crawl_queue q ON q.id = a.queue_id
              WHERE q.batch_id = :d ORDER BY a.queue_id, a.id DESC"""
    states = dict((await s.execute(text(f"SELECT coalesce(page_state, 'UNKNOWN'), count(*) FROM ({last}) x GROUP BY 1"), {"d": d["id"]})).all())
    t = (await s.execute(text(f"""SELECT count(*) AS attempted, count(*) FILTER (WHERE http_status IS NOT NULL) AS fetched,
            count(*) FILTER (WHERE anchors_extracted IS NOT NULL) AS parsed, count(*) FILTER (WHERE renderer = 'PLAYWRIGHT' AND outcome = 'ok') AS rendered,
            count(*) FILTER (WHERE target_links_matched > 0) AS pages_with_target_link,
            coalesce(sum(target_links_matched), 0) AS link_occurrences, coalesce(sum(backlinks_inserted), 0) AS new_backlinks_inserted,
            count(*) FILTER (WHERE jsonb_path_exists(redirect_chain, '$[*] ? (@.target_match == true)')) AS pages_with_redirect_backlink
            FROM ({last}) x"""), {"d": d["id"]})).mappings().one()
    reasons: dict[str, int] = {}
    for r in d["rejected"]:
        reasons[r["reason"]] = reasons.get(r["reason"], 0) + 1
    return {
        "batch": batch_number, "status": d["status"],
        "search": {"results": d["results_received"], "rejected": len(d["rejected"]), "rejected_by_reason": reasons,
                   "already_known": d["duplicate_urls"], "new_unique_urls_queued": d["unique_urls_discovered"],
                   "reconciles": d["results_received"] == len(d["rejected"]) + d["duplicate_urls"] + d["unique_urls_discovered"]},
        "queue": {"jobs_created": d["crawl_jobs_created"], **queue},
        "pages_by_state": states,
        "summary": {  # every number is a count of stored latest-attempt rows; blocked/failed pages never inflate fetched_pages
            "fetched_pages": sum(states.get(k, 0) for k in ("TARGET_LINK_FOUND", "NO_TARGET_LINK_FOUND", "JS_RENDER_REQUIRED")),
            "blocked_pages": sum(states.get(k, 0) for k in ("HTTP_403", "AUTH_REQUIRED", "BLOCKED")),
            "rate_limited_pages": states.get("HTTP_429", 0), "robots_disallowed": states.get("ROBOTS_DISALLOWED", 0),
            "interrupted_pages": states.get("INTERRUPTED", 0),
            "failed_pages": sum(v for k, v in states.items() if k not in (
                "TARGET_LINK_FOUND", "NO_TARGET_LINK_FOUND", "JS_RENDER_REQUIRED", "HTTP_403", "AUTH_REQUIRED", "BLOCKED", "HTTP_429",
                "ROBOTS_DISALLOWED", "INTERRUPTED"))},
        "pages": {k: int(v) for k, v in t.items()},
        "not_yet_attempted": sum(queue.get(k, 0) for k in ("pending", "leased", "running", "retry_wait")),
    }
