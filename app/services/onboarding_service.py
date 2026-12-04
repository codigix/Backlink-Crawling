import logging
from datetime import timedelta

from app.core.config import Settings
from app.core.logging import log
from app.integrations.base import BacklinkProvider
from app.models import Business
from app.repositories import backlink_repository
from app.repositories import business_repository as biz_repo
from app.schemas.business import BusinessOut
from app.schemas.sync import OnboardResponse
from app.services.sync_service import SessionFactory, run_sync, utcnow
from app.utils.domain_normalizer import normalize_domain  # raises InvalidDomainError

logger = logging.getLogger(__name__)


def _due(b: Business) -> bool:
    return b.next_refresh_at is None or b.next_refresh_at <= utcnow()


async def _response(sf: SessionFactory, status: str, served_from: str, message: str, business_id: int, sync=None) -> OnboardResponse:
    """Always re-reads the business so the response reflects what is committed."""
    async with sf() as s:
        b = await s.get(Business, business_id)
        total = (await backlink_repository.link_counts(s, business_id))["total_link_count"]  # provider rows have no placement: report what was stored
    return OnboardResponse(status=status, served_from=served_from, message=message, business=BusinessOut.model_validate(b),
                           backlink_count=total, referring_domain_count=b.referring_domain_count, sync=sync)


async def onboard(sf: SessionFactory, settings: Settings, providers: list[BacklinkProvider], raw_url: str) -> OnboardResponse:
    nd = normalize_domain(raw_url)
    async with sf() as s, s.begin():
        business, created = await biz_repo.get_or_create(s, nd.host, nd.registered_domain, raw_url.strip())

    if not created and not _due(business):  # Scenario B: serve from PostgreSQL, zero provider calls
        if business.status == "syncing":
            return await _response(sf, "in_progress", "database", "A sync is already running for this business.", business.id)
        if business.status in ("sync_failed", "partial"):
            return await _response(sf, "retry_scheduled", "database",
                                   f"This business is already present. Last sync was {business.status}; next attempt at {business.next_refresh_at:%Y-%m-%d %H:%M} UTC. "
                                   "Returning stored data.", business.id)
        return await _response(sf, "already_exists", "database",
                               "This business is already present. Stored data returned from PostgreSQL; no provider was called.", business.id)

    # Scenarios A/C: the atomic claim guarantees a single sync per business even under concurrent requests.
    async with sf() as s, s.begin():
        claimed = await biz_repo.claim_sync(s, business.id, utcnow(), timedelta(minutes=settings.sync_lock_timeout_minutes))
    if claimed is None:
        return await _response(sf, "in_progress", "database", "Another request is already syncing this business.", business.id)

    sync_type = "initial" if claimed.last_successful_sync_at is None else "refresh"
    log(logger, "sync started", business=claimed.normalized_domain, sync_type=sync_type)
    try:
        summary = await run_sync(sf, settings, providers, claimed, sync_type)
    except Exception:
        # Unexpected crash: release the lock so the business is not stuck until the lock times out.
        logger.exception("sync crashed")
        async with sf() as s, s.begin():
            await biz_repo.finish_sync(s, claimed.id, status="sync_failed", now=utcnow(), success=False,
                                       next_refresh_at=utcnow() + timedelta(minutes=settings.failure_retry_minutes))
        raise

    verb = "onboarded" if sync_type == "initial" else "refreshed"
    if summary.status == "failed":
        return await _response(sf, "failed", "providers", "All providers failed; onboarding is NOT complete.", claimed.id, summary)
    if summary.status == "partial":
        return await _response(sf, "partial", "providers",
                               f"{summary.failed_providers} provider(s) failed; successful results were kept.", claimed.id, summary)
    return await _response(sf, verb, "providers", f"Business {verb}.", claimed.id, summary)
