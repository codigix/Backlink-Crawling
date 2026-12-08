from datetime import datetime, timedelta

from sqlalchemy import delete, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Business, SyncHistory


async def get_by_domain(s: AsyncSession, normalized_domain: str) -> Business | None:
    return (await s.execute(select(Business).where(Business.normalized_domain == normalized_domain))).scalar_one_or_none()


async def get_or_create(s: AsyncSession, host: str, normalized_domain: str, original_url: str) -> tuple[Business, bool]:
    """Race-free: the unique constraint on normalized_domain decides who creates the row."""
    stmt = (
        pg_insert(Business)
        .values(domain=host, original_url=original_url[:2048], normalized_domain=normalized_domain, status="new")
        .on_conflict_do_nothing(index_elements=["normalized_domain"])
        .returning(Business)
    )
    created = (await s.execute(stmt)).scalar_one_or_none()
    if created:
        return created, True
    return await get_by_domain(s, normalized_domain), False


async def claim_sync(s: AsyncSession, business_id: int, now: datetime, lock_timeout: timedelta) -> Business | None:
    """Atomically decide that this caller runs the sync: business must be due for refresh and not
    already syncing (or the sync lock is stale). Concurrent callers block on the row lock, then see
    status='syncing' and get None. Also closes 'running' history rows of an abandoned sync."""
    stmt = (
        update(Business)
        .where(
            Business.id == business_id,
            (Business.next_refresh_at.is_(None)) | (Business.next_refresh_at <= now),
            (Business.status != "syncing") | (Business.sync_started_at < now - lock_timeout),
        )
        .values(status="syncing", sync_started_at=now)
        .returning(Business)
    )
    claimed = (await s.execute(stmt)).scalar_one_or_none()
    if claimed:
        await s.execute(
            update(SyncHistory)
            .where(SyncHistory.business_id == business_id, SyncHistory.status == "running")
            .values(status="failed", error_code="abandoned", error_message="sync abandoned; lock reclaimed", completed_at=now)
        )
    return claimed


async def delete_if_idle(s: AsyncSession, business_id: int, now: datetime, lock_timeout: timedelta) -> Business | None:
    """Delete unless a live sync holds the business. Child rows (backlinks, sources, observations,
    referring domains, sync history) go with it through ON DELETE CASCADE foreign keys."""
    await s.execute(text("SET LOCAL statement_timeout = 0"))  # cascade over large child tables outlives the role's timeout; scoped to this transaction
    stmt = (delete(Business)
            .where(Business.id == business_id,
                   (Business.status != "syncing") | (Business.sync_started_at < now - lock_timeout))
            .returning(Business))
    return (await s.execute(stmt)).scalar_one_or_none()


async def finish_sync(s: AsyncSession, business_id: int, *, status: str, now: datetime,
                      next_refresh_at: datetime, success: bool) -> None:
    values = {"status": status, "next_refresh_at": next_refresh_at, "sync_started_at": None}
    if success:
        values["last_successful_sync_at"] = now
    await s.execute(update(Business).where(Business.id == business_id).values(**values))
