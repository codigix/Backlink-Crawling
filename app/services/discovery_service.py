"""Pipeline stages that run in the worker (never in an HTTP request): profile -> queries -> Keenable search -> crawl queue."""
import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import Settings
from app.core.logging import log
from app.integrations.base import ProviderAuthError, ProviderBalanceError, ProviderError, ProviderRateLimited
from app.integrations.keenable import KeenableClient
from app.integrations.llm import LLMClient
from app.models import Business, BusinessProfile, BusinessSearchQuery, PipelineRun
from app.repositories import crawl_queue_repository as queue
from app.services import coordinator, profile_service, query_service, scheduler
from app.services.crawl_service import make_item
from app.services.site_extractor import SiteUnreachable, extract_site
from app.services.sync_service import utcnow
from app.crawler.extractor import reg_domain_of_url
from app.crawler.pubdate import parse_date

logger = logging.getLogger(__name__)
MAX_QUERY_ATTEMPTS = 3


# ---------------- job queue (profile / search stages) ----------------

async def enqueue_job(s, business_id: int, stage: str, now: datetime, delay: timedelta = timedelta(0)) -> bool:
    """Idempotent: a business has at most one live job per stage (partial unique index)."""
    res = await s.execute(pg_insert(PipelineRun).values(business_id=business_id, stage=stage, status="queued", run_after=now + delay)
                          .on_conflict_do_nothing(index_elements=["business_id", "stage"],
                                                  index_where=text("status IN ('queued','running')")).returning(PipelineRun.id))
    return res.scalar_one_or_none() is not None


async def claim_job(sf: async_sessionmaker, worker_id: str, settings: Settings, now: datetime | None = None) -> PipelineRun | None:
    """Atomic claim (SKIP LOCKED). A 'running' job whose lease expired (worker died) is claimable again."""
    now = now or utcnow()
    async with sf() as s, s.begin():
        if settings.scheduler_enabled:
            await scheduler.lock_active_turns(s)  # the gate below is evaluated against turns that cannot change until this claim commits
        sub = select(PipelineRun.id).where(
            ((PipelineRun.status == "queued") & (PipelineRun.run_after <= now)) |
            ((PipelineRun.status == "running") & (PipelineRun.lease_expires_at < now)))
        if settings.scheduler_enabled:  # central scheduler: only businesses holding a turn start profile work
            sub = sub.where(text(scheduler.gate_sql("pipeline_runs.business_id")))
        sub = sub.order_by(PipelineRun.run_after, PipelineRun.id).limit(1).with_for_update(skip_locked=True)
        return (await s.execute(update(PipelineRun).where(PipelineRun.id.in_(sub)).values(
            status="running", lease_owner=worker_id, lease_expires_at=now + timedelta(seconds=settings.job_lease_seconds),
            started_at=now, attempts=PipelineRun.attempts + 1).returning(PipelineRun))).scalar_one_or_none()


async def _finish_job(sf, job_id: int, status: str, detail: dict, error: str | None = None, requeue_in: timedelta | None = None) -> None:
    async with sf() as s, s.begin():
        if requeue_in is not None:  # back to the queue for a later retry (same row, so history stays one job)
            await s.execute(update(PipelineRun).where(PipelineRun.id == job_id).values(
                status="queued", run_after=utcnow() + requeue_in, lease_owner=None, lease_expires_at=None, error=error, detail=detail))
        else:
            await s.execute(update(PipelineRun).where(PipelineRun.id == job_id).values(
                status=status, completed_at=utcnow(), lease_owner=None, lease_expires_at=None, error=error, detail=detail))


async def process_job(sf: async_sessionmaker, settings: Settings, llm: LLMClient | None, keenable: KeenableClient | None,
                      job: PipelineRun, http_client=None) -> None:
    try:
        if job.stage == "profile":
            await run_profile_stage(sf, settings, llm, job, http_client)
        elif job.stage == "search":  # legacy one-shot job: searching is now the coordinator's continuous loop
            await _finish_job(sf, job.id, "done", {"note": "superseded by the discovery batch coordinator"})
        else:
            await _finish_job(sf, job.id, "failed", {}, f"unknown stage {job.stage}")
    except Exception as e:  # noqa: BLE001 - a job must never kill the worker
        log(logger, "pipeline job crashed", level=logging.ERROR, job_id=job.id, stage=job.stage, error=repr(e)[:300])
        retry = job.attempts < 3
        await _finish_job(sf, job.id, "failed", {}, f"unexpected_error: {type(e).__name__}",
                          requeue_in=timedelta(minutes=10) if retry else None)


# ---------------- profile stage ----------------

async def run_profile_stage(sf: async_sessionmaker, settings: Settings, llm: LLMClient | None, job: PipelineRun,
                            http_client=None) -> None:
    async with sf() as s:
        biz = await s.get(Business, job.business_id)
    if biz is None:
        return await _finish_job(sf, job.id, "failed", {}, "business deleted")
    try:
        pages = await extract_site(biz.normalized_domain, settings, http_client)
    except SiteUnreachable as e:
        retry = job.attempts < 3
        return await _finish_job(sf, job.id, "failed", {"reason": "site_unreachable"}, str(e)[:300],
                                 requeue_in=timedelta(minutes=30) if retry else None)
    if not any(p.text or p.title or p.h1 for p in pages):
        return await _finish_job(sf, job.id, "failed", {"reason": "empty_website_content"}, "website had no readable content")

    prof, source, model = await profile_service.build_profile(llm, biz.normalized_domain, pages, settings)
    now = utcnow()
    async with sf() as s, s.begin():
        row, is_new = await profile_service.save_profile(s, biz.id, prof, source, model, pages, now)
        if prof.business_name and not biz.business_name:
            await s.execute(update(Business).where(Business.id == biz.id).values(business_name=prof.business_name[:255]))
        have = (await s.execute(select(BusinessSearchQuery.normalized_query).where(
            BusinessSearchQuery.business_id == biz.id, BusinessSearchQuery.profile_hash == row.profile_hash))).scalars().all()
    new_queries = 0
    if not have:  # a profile version that already has queries never regenerates them
        qs = await query_service.generate_queries(llm, prof, biz.normalized_domain, settings)
        async with sf() as s, s.begin():
            new_queries = await query_service.save_queries(s, biz.id, row.profile_hash, qs, now, profile_id=row.id)
    async with sf() as s, s.begin():
        await coordinator.ensure_state(s, biz.id)
        if is_new:  # a new profile version is new search space: restart an exhausted/errored loop (never a user pause)
            await s.execute(text("""UPDATE pipeline_states SET status = 'RUNNING', reason = NULL, consecutive_empty_batches = 0,
                                    consecutive_errors = 0, next_attempt_at = NULL WHERE business_id = :b AND status IN ('EXHAUSTED','ERROR')"""),
                            {"b": biz.id})
    await _finish_job(sf, job.id, "done", {"profile_version": row.version, "profile_is_new": is_new, "profile_source": source,
                                           "pages_read": len(pages), "queries_created": new_queries, "confidence": prof.confidence,
                                           "discovery_loop": "started"})


# ---------------- scheduling helpers ----------------

async def seed_verification(sf: async_sessionmaker, settings: Settings, business_id: int) -> int:
    """Queue the source pages of already-stored backlinks (APIBacklinks) so the crawler can verify them."""
    async with sf() as s, s.begin():
        rows = (await s.execute(text("""
            SELECT DISTINCT ON (normalized_source_url) source_url FROM backlink_records WHERE business_id = :b
            ORDER BY normalized_source_url, last_seen DESC LIMIT :n"""), {"b": business_id, "n": settings.crawlee_verify_seed_limit})).all()
        items = [it for (u,) in rows if (it := make_item(u, provider="verification", priority=90, depth=0, source_ref="verify"))]
        _, new_rows = await queue.enqueue(s, business_id, items, utcnow(), settings)
    return new_rows


async def schedule_rediscovery(sf: async_sessionmaker, settings: Settings, now: datetime | None = None) -> int:
    """Periodic refresh: re-read the website for businesses whose profile is older than DISCOVERY_SEARCH_REFRESH_DAYS.
    If the profile changed, a new version and new queries follow; if not, queries last run before the refresh
    window are run again so new Keenable results can surface."""
    now = now or utcnow()
    cutoff = now - timedelta(days=settings.discovery_search_refresh_days)
    n = 0
    async with sf() as s, s.begin():
        due = (await s.execute(select(BusinessProfile.business_id).where(BusinessProfile.is_current,
                                                                         BusinessProfile.last_confirmed_at < cutoff))).scalars().all()
        for bid in due:
            await s.execute(text("""UPDATE business_search_queries SET status = 'pending', attempts = 0, is_rediscovery = true
                WHERE business_id = :b AND status = 'done' AND executed_at < :c
                  AND profile_hash = (SELECT profile_hash FROM business_profiles WHERE business_id = :b AND is_current)"""),
                            {"b": bid, "c": cutoff})
            await s.execute(text("""UPDATE pipeline_states SET status = 'RUNNING', reason = NULL, consecutive_empty_batches = 0
                                    WHERE business_id = :b AND status = 'EXHAUSTED'"""), {"b": bid})  # a scheduled cycle restarts the loop
            n += await enqueue_job(s, bid, "profile", now)
    return n


def now_utc() -> datetime:
    return datetime.now(UTC)
