from datetime import datetime

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import SyncHistory


async def start(s: AsyncSession, business_id: int, provider: str, sync_type: str, now: datetime) -> int:
    row = SyncHistory(business_id=business_id, provider=provider, sync_type=sync_type, status="running",
                      started_at=now, sync_metadata={})
    s.add(row)
    await s.flush()
    return row.id


async def finish(s: AsyncSession, sync_id: int, *, status: str, now: datetime, received: int = 0, inserted: int = 0,
                 existing: int = 0, observations: int = 0, error_code: str | None = None,
                 error_message: str | None = None, metadata: dict | None = None) -> None:
    await s.execute(update(SyncHistory).where(SyncHistory.id == sync_id).values(
        status=status, completed_at=now, records_received=received, records_inserted=inserted,
        records_existing=existing, observations_recorded=observations, error_code=error_code,
        error_message=error_message, sync_metadata=metadata or {}))


async def last_success_by_provider(s: AsyncSession, business_id: int) -> dict[str, datetime]:
    rows = await s.execute(
        select(SyncHistory.provider, func.max(SyncHistory.completed_at))
        .where(SyncHistory.business_id == business_id, SyncHistory.status == "success")
        .group_by(SyncHistory.provider))
    return dict(rows.all())
