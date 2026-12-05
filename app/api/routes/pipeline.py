from typing import Annotated

from fastapi import APIRouter, Depends, Response
from sqlalchemy import text

from app.api.deps import Page, PageSize, Session, get_session_factory, get_settings
from app.core.config import Settings
from app.schemas.pipeline import BatchPage, ControlResponse, JobPage, PipelineStatus, StartResponse, UrlPage
from app.services import pipeline_service

router = APIRouter(prefix="/discovery/pipeline", tags=["pipeline"])


@router.post("/{target_domain:path}/start", response_model=StartResponse, status_code=202,
             summary="Start/resume profile -> Keenable discovery -> Crawlee crawling. Input: domain or URL.")
async def start(target_domain: str, response: Response, settings: Annotated[Settings, Depends(get_settings)],
                sf=Depends(get_session_factory)):
    """Only queues work (HTTP 202). The long-running part is done by `python -m app.workers.crawlee_worker`."""
    result = await pipeline_service.start(sf, settings, target_domain)
    if result.status in ("already_running", "held"):
        response.status_code = 200
    return result


@router.get("/{target_domain:path}/status", response_model=PipelineStatus, summary="Pipeline progress (PostgreSQL only).")
async def status(target_domain: str, session: Session):
    return await pipeline_service.status(session, target_domain)


@router.get("/{target_domain:path}/urls", response_model=UrlPage, summary="Discovered URLs and their crawl state, newest first.")
async def urls(target_domain: str, session: Session, page: Page = 1, page_size: PageSize = 50):
    return await pipeline_service.urls(session, target_domain, page=page, page_size=page_size)


@router.get("/{target_domain:path}/jobs", response_model=JobPage, summary="Profile/search job history, newest first.")
async def jobs(target_domain: str, session: Session, page: Page = 1, page_size: PageSize = 50):
    return await pipeline_service.jobs(session, target_domain, page=page, page_size=page_size)


@router.get("/{target_domain:path}/batches", response_model=BatchPage, summary="Discovery batches (one per search query), newest first.")
async def batches(target_domain: str, session: Session, page: Page = 1, page_size: PageSize = 50):
    return await pipeline_service.batches(session, target_domain, page=page, page_size=page_size)


@router.get("/{target_domain:path}/batches/{batch_number}/coverage",
            summary="Where every URL of one batch stands: rejected (with reasons), queued, fetched, parsed, blocked, backlinks found.")
async def batch_coverage(target_domain: str, batch_number: int, session: Session):
    from fastapi import HTTPException
    out = await pipeline_service.batch_coverage(session, target_domain, batch_number)
    if out is None:
        raise HTTPException(404, "batch not found")
    return out


@router.post("/{target_domain:path}/pause", response_model=ControlResponse, summary="Stop starting new searches (current batch finishes).")
async def pause(target_domain: str, sf=Depends(get_session_factory)):
    return await pipeline_service.pause(sf, target_domain)


@router.post("/{target_domain:path}/resume", response_model=ControlResponse, summary="Resume a paused/exhausted/errored discovery loop.")
async def resume(target_domain: str, sf=Depends(get_session_factory)):
    return await pipeline_service.resume(sf, target_domain)


@router.get("/crawling-now")
async def crawling_now(session: Session) -> list[dict]:
    """Businesses with crawl work in flight right now (leased/running), busiest first."""
    rows = (await session.execute(text("""
        SELECT b.normalized_domain, count(*) FILTER (WHERE q.status = 'running'), count(*) FILTER (WHERE q.status = 'leased')
        FROM crawl_queue q JOIN businesses b ON b.id = q.business_id
        WHERE q.status IN ('leased','running') AND q.lease_expires_at > now()
        GROUP BY b.normalized_domain ORDER BY 2 DESC, 3 DESC"""))).all()
    return [{"business": d, "running": r, "leased": l} for d, r, l in rows]
