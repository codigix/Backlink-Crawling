import asyncio
import logging
import time
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.logging import log
from app.integrations.base import BacklinkProvider, ProviderError, ProviderResult
from app.models import Business
from app.repositories import backlink_repository as bl_repo
from app.repositories import business_repository as biz_repo
from app.repositories import sync_repository as sync_repo
from app.schemas.sync import ProviderSyncStats, SyncSummary
from app.services import deduplication_service as dedup

logger = logging.getLogger(__name__)
SessionFactory = async_sessionmaker[AsyncSession]


def utcnow() -> datetime:
    return datetime.now(UTC)


async def run_sync(sf: SessionFactory, settings: Settings, providers: list[BacklinkProvider],
                   business: Business, sync_type: str) -> SyncSummary:
    """Collect from every eligible provider concurrently (no DB transaction open during provider
    calls), persist each provider's result in its own short transaction, then close the sync."""
    t0, now = time.monotonic(), utcnow()
    async with sf() as s, s.begin():
        last_ok = await sync_repo.last_success_by_provider(s, business.id)

    stats: list[ProviderSyncStats] = []
    eligible: list[BacklinkProvider] = []
    for p in providers:
        done = last_ok.get(p.name)
        if sync_type == "refresh" and p.refresh_days and done and now - done < timedelta(days=p.refresh_days):
            stats.append(ProviderSyncStats(provider=p.name, status="skipped",
                                           detail=f"data refreshes every {p.refresh_days} days; last sync {done.date()}"))
        else:
            eligible.append(p)

    async with sf() as s, s.begin():
        ids = {p.name: await sync_repo.start(s, business.id, p.name, sync_type, now) for p in eligible}

    results = await asyncio.gather(
        *(p.collect(business.normalized_domain, settings.max_records_per_provider) for p in eligible),
        return_exceptions=True)

    for p, res in zip(eligible, results):  # sequential persistence: no cross-provider lock contention
        if isinstance(res, BaseException):
            stats.append(await _record_failure(sf, ids[p.name], p.name, res))
            continue
        try:
            stats.append(await _persist(sf, business, p.name, ids[p.name], res))
        except Exception as e:  # DB failure: transaction rolled back, nothing partial kept
            stats.append(await _record_failure(sf, ids[p.name], p.name, e))

    attempted = [x for x in stats if x.status != "skipped"]
    failed = [x for x in attempted if x.status == "failed"]
    status = "failed" if attempted and len(failed) == len(attempted) else "partial" if failed else "success"
    end = utcnow()
    if status == "success":
        nxt, ok = end + timedelta(days=settings.refresh_interval_days), True
    elif status == "partial":
        nxt, ok = end + timedelta(hours=settings.partial_retry_hours), True
    else:
        nxt, ok = end + timedelta(minutes=settings.failure_retry_minutes), False
    async with sf() as s, s.begin():
        await biz_repo.finish_sync(s, business.id, now=end, next_refresh_at=nxt, success=ok,
                                   status={"success": "active", "partial": "partial", "failed": "sync_failed"}[status])
    summary = SyncSummary(
        sync_type=sync_type, status=status, duration_ms=int((time.monotonic() - t0) * 1000),
        records_received=sum(x.records_received for x in stats), records_inserted=sum(x.records_inserted for x in stats),
        records_existing=sum(x.records_existing for x in stats),
        observations_recorded=sum(x.observations_recorded for x in stats), failed_providers=len(failed), providers=stats)
    log(logger, "sync finished", business=business.normalized_domain, **summary.model_dump(exclude={"providers"}))
    return summary


async def _persist(sf: SessionFactory, business: Business, provider: str, sync_id: int,
                   res: ProviderResult) -> ProviderSyncStats:
    now = utcnow()
    prepared = dedup.prepare_backlinks(business.id, business.normalized_domain, res.backlinks, now)
    domains = dedup.prepare_domains(business.normalized_domain, res.domains, now)
    async with sf() as s, s.begin():
        await bl_repo.lock_business_counters(s, business.id)  # before link-row writes: see lock_business_counters
        ins = ex = obs = 0
        if prepared.rows:
            ins, ex, obs = await bl_repo.upsert_backlinks(s, prepared.rows, sync_id=sync_id, provider=provider, now=now)
        if domains:
            await bl_repo.upsert_provider_domains(s, business.id, domains, now)
        if prepared.rows or domains:
            await bl_repo.refresh_aggregates(s, business.id, now)
        meta = {**res.metadata, "duplicates_in_response": prepared.duplicates_in_response,
                "self_links_skipped": prepared.self_links_skipped, "domains_stored": len(domains)}
        await sync_repo.finish(s, sync_id, status="success", now=now, received=res.received, inserted=ins,
                               existing=ex, observations=obs, metadata=meta)
    return ProviderSyncStats(provider=provider, status="success", records_received=res.received,
                             records_inserted=ins, records_existing=ex, observations_recorded=obs)


async def _record_failure(sf: SessionFactory, sync_id: int, provider: str, err: BaseException) -> ProviderSyncStats:
    if isinstance(err, ProviderError):
        code, msg = err.code, str(err)[:500]
    else:  # never leak internals/secrets into responses
        code, msg = "unexpected_error", "unexpected error while syncing"
        log(logger, "unexpected sync error", level=logging.ERROR, provider=provider, error=repr(err))
    async with sf() as s, s.begin():
        await sync_repo.finish(s, sync_id, status="failed", now=utcnow(), error_code=code, error_message=msg)
    return ProviderSyncStats(provider=provider, status="failed", error_code=code, error_message=msg)
